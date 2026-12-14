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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import io.github.jbellis.jvector.graph.StreamingAffineInt8Index;
import io.github.jbellis.jvector.graph.StreamingPQIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.ByteSequence;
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
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.utils.ObjectSizes;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Live (memtable) vector indexes return the right rows through every change a memtable allows: inserts, upserts, every
 * kind of delete, vectors shared by several rows and deleted then added back, flushes (including of a memtable whose
 * index is still cold, or whose rows are all deleted) and truncation, with searches running while memtables flush and
 * are discarded. Each case runs with today's full-precision live index, with the Affine INT8 (AINT8) live index, which
 * builds its graph with 8-bit codes and reranks with the full-precision vectors that a trie memtable stores (other
 * memtables keep their own copies), and with the PQ live index, which does the same with PQ codes.
 * <p>
 * Every search asks for the whole live graph ({@code rerank_k} at least the number of distinct vectors, brute force
 * off), so its results must be the exact nearest rows of a model of the table.
 */
@RunWith(Parameterized.class)
public class VectorLiveIndexTest extends VectorTester
{
    private static final int DIMENSION = 16;

    @Parameterized.Parameter
    public String liveIndex;
    /** The live index setting: fp or aint8. */
    @Parameterized.Parameter(1)
    public String kind;
    @Parameterized.Parameter(2)
    public int coldStartVectors;
    @Parameterized.Parameter(3)
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ "fp-trie", "fp", 1024, "trie" },
                       new Object[]{ "aint8-trie", "aint8", 16, "trie" },
                       new Object[]{ "aint8-cold-trie", "aint8", 100_000, "trie" },
                       new Object[]{ "aint8-skiplist", "aint8", 16, "skiplist" },
                       // PQ trains after at least its 256 clusters' worth of vectors
                       new Object[]{ "pq-trie", "pq", 256, "trie" });
    }

    private final Random random = new Random(42);
    /** The model: each live row's vector, by primary key. */
    private final Map<Key, float[]> rows = new HashMap<>();
    /** A shared offset, so vectors are far from zero and AINT8's centering matters. */
    private final float[] offset = new float[DIMENSION];

    private String previousLiveIndex;
    private int previousColdStart;
    private boolean previousEnableNvq;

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
    public void setUpLiveIndex()
    {
        previousLiveIndex = CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.getString();
        previousColdStart = CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_TRAINING_VECTORS.getInt();
        previousEnableNvq = CassandraRelevantProperties.SAI_VECTOR_ENABLE_NVQ.getBoolean();
        CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.setString(kind);
        CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_TRAINING_VECTORS.setInt(coldStartVectors);
        // search the graph, never brute force, so the live index's codes and reranking are what is tested
        setMaxBruteForceRows(0);
        for (int d = 0; d < DIMENSION; d++)
            offset[d] = 3 * (float) random.nextGaussian();
    }

    @After
    public void restoreLiveIndex()
    {
        CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.setString(previousLiveIndex);
        CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_TRAINING_VECTORS.setInt(previousColdStart);
        SAIUtil.setEnableNVQ(previousEnableNvq);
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
            assertTrue(liveIndex + " " + similarity + " query " + q + " returned rows that aren't live: " + found,
                       rows.keySet().containsAll(found));
            expectedRows += expected.size();
            for (Key key : expected)
                if (!found.contains(key))
                    missed++;
        }
        assertTrue(liveIndex + " " + similarity + " missed " + missed + " of " + expectedRows + " nearest rows",
                   missed <= Math.max(1, expectedRows / 50));
    }

    private VectorMemtableIndex memtableIndex()
    {
        var cfs = getCurrentColumnFamilyStore();
        var index = (StorageAttachedIndex) cfs.indexManager.listIndexes().iterator().next();
        return (VectorMemtableIndex) index.getIndexContext().getLiveMemtables().get(cfs.getCurrentMemtable());
    }

    /**
     * On a trie memtable an AINT8 index reads the memtable's stored vectors once each write completes, cold or not,
     * and keeps no copies of its own; every other configuration keeps one per distinct vector, as today.
     */
    private void assertCopies()
    {
        var index = memtableIndex();
        if (index == null)
            return;
        boolean compressed = !kind.equals("fp");
        assertEquals(liveIndex, compressed, index.hasCompressedLiveIndex());
        if (compressed && memtable.equals("trie"))
            assertEquals(liveIndex, 0, index.vectorsHoldingCopies());
        else
            assertEquals(liveIndex, index.getRowCount(), index.vectorsHoldingCopies());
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
    // Flush and the live index's lifecycle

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
        Assume.assumeTrue(kind.equals("aint8") && coldStartVectors < 100);
        createVectorTable("euclidean");
        load(10, 10);
        float[] expected = meanOfRows();
        flush();
        write(10, 0, randomVector());
        var model = (StreamingAffineInt8Index.Model) memtableIndex().liveIndexStartModel();
        assertNotNull(model);
        assertEquals(100, model.count());
        assertMean(expected, model.mean());
        assertExact("euclidean", 10);
    }

    /** live_index_finish_model_at_flush fixes a cold live index's model at flush, and the next index starts from it. */
    @Test
    public void testFinishModelAtFlush()
    {
        Assume.assumeFalse(kind.equals("fp"));
        // an index that never reaches its training count stays cold, and fixes its model at flush only when asked
        CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_TRAINING_VECTORS.setInt(100_000);
        CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_FINISH_MODEL_AT_FLUSH.setBoolean(true);
        try
        {
            createVectorTable("euclidean");
            load(30, 10); // at least PQ's 256 clusters
            flush();
            write(30, 0, randomVector());
            assertNotNull(memtableIndex().liveIndexStartModel());
            assertExact("euclidean", 10);
        }
        finally
        {
            CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_FINISH_MODEL_AT_FLUSH.setBoolean(false);
        }
    }

    /** The next memtable's PQ index starts from the PQ of the newest flushed segment, as flushes reuse it. */
    @Test
    public void testPqStartsFromOnDiskPq()
    {
        Assume.assumeTrue(kind.equals("pq"));
        createVectorTable("euclidean");
        load(11, 100); // enough rows for the flush to write PQ
        flush();
        write(11, 0, randomVector());
        var model = (StreamingPQIndex.Model) memtableIndex().liveIndexStartModel();
        assertNotNull(model);
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        var segment = sai.getIndexContext().getView().getIndexes().iterator().next().getSegments().get(0);
        var pq = ((V2VectorIndexSearcher) segment.getIndexSearcher()).getPQ();
        assertEquals(pq, model.codebooks());
        assertExact("euclidean", 10);

        // the next flush reuses the same PQ, so it writes the live index's codes as they are: they must be the codes
        // of the rows' vectors at their written ordinals
        load(12, 50);
        flush();
        var vts = VectorizationProvider.getInstance().getVectorTypeSupport();
        var indexes = new ArrayList<>(sai.getIndexContext().getView().getIndexes());
        assertEquals(2, indexes.size());
        int checked = 0;
        for (var index : indexes)
        {
            var newest = index.getSegments().get(0);
            var searcher = (V2VectorIndexSearcher) newest.getIndexSearcher();
            if (newest == segment || !(searcher.graph.getCompressedVectors() instanceof PQVectors))
                continue;
            var codes = (PQVectors) searcher.graph.getCompressedVectors();
            assertEquals(pq, codes.getCompressor());
            try (var ordinalsView = searcher.graph.getOrdinalsView();
                 var pkm = newest.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap())
            {
                for (long i = newest.metadata.minSSTableRowId; i <= newest.metadata.maxSSTableRowId; i++)
                {
                    var primaryKey = pkm.primaryKeyFromRowId(i);
                    var key = new Key(Int32Type.instance.compose(primaryKey.partitionKey().getKey()),
                                      Int32Type.instance.compose(primaryKey.clustering().bufferAt(0)));
                    int ordinal = ordinalsView.getOrdinalForRowId(Math.toIntExact(i - newest.metadata.segmentRowIdOffset));
                    var expected = pq.encode(vts.createFloatVector(rows.get(key)));
                    var actual = codes.get(ordinal);
                    for (int b = 0; b < expected.length(); b++)
                        assertEquals(key + " byte " + b, expected.get(b), actual.get(b));
                    checked++;
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
        assertEquals(600, checked); // pk 0-11, ck 0-49, row 11:0 included
    }

    /**
     * With fused PQ, a flush that keeps the live PQ index's codebook writes the live index's codes as the fused codes:
     * every node's packed neighbor codes must be the codes of those neighbors' vectors.
     */
    @Test
    public void testPqFusedFlushWritesLiveCodes() throws IOException
    {
        Assume.assumeTrue(kind.equals("pq"));
        boolean previousFused = JVectorVersionUtil.ENABLE_FUSED;
        SAIUtil.setCurrentVersion(Version.GA);
        SAIUtil.setEnableFused(true);
        try
        {
            createVectorTable("euclidean");
            load(11, 100); // enough rows for the flush to write PQ
            flush();
            var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
            var first = sai.getIndexContext().getView().getIndexes().iterator().next().getSegments().get(0);
            // the next memtable's PQ index starts from the flushed PQ, which its flush keeps (too few rows to refine)
            load(12, 50);
            var model = (StreamingPQIndex.Model) memtableIndex().liveIndexStartModel();
            assertNotNull(model);
            flush();

            int maxDegree = sai.getIndexContext().getIndexWriterConfig().getAnnMaxDegree();
            var vts = VectorizationProvider.getInstance().getVectorTypeSupport();
            int checked = 0;
            for (var index : sai.getIndexContext().getView().getIndexes())
            {
                var segment = index.getSegments().get(0);
                if (segment == first)
                    continue; // its rows were overwritten since
                var searcher = (V2VectorIndexSearcher) segment.getIndexSearcher();
                var pq = searcher.getPQ();
                assertEquals(model.codebooks(), pq);
                int subspaces = pq.getSubspaceCount();
                Map<Integer, ByteSequence<?>> expected = new HashMap<>();
                try (var ordinalsView = searcher.graph.getOrdinalsView();
                     var pkm = segment.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap())
                {
                    for (long i = segment.metadata.minSSTableRowId; i <= segment.metadata.maxSSTableRowId; i++)
                    {
                        var primaryKey = pkm.primaryKeyFromRowId(i);
                        var key = new Key(Int32Type.instance.compose(primaryKey.partitionKey().getKey()),
                                          Int32Type.instance.compose(primaryKey.clustering().bufferAt(0)));
                        int ordinal = ordinalsView.getOrdinalForRowId(Math.toIntExact(i - segment.metadata.segmentRowIdOffset));
                        expected.put(ordinal, pq.encode(vts.createFloatVector(rows.get(key))));
                    }
                }
                try (var view = searcher.graph.getView())
                {
                    var packed = new FusedPQ(maxDegree, pq).new PackedNeighbors((OnDiskGraphIndex.View) view);
                    var codes = vts.createByteSequence(maxDegree * subspaces);
                    for (int node : expected.keySet())
                    {
                        packed.readInto(node, codes);
                        var neighbors = view.getNeighborsIterator(0, node);
                        for (int slot = 0; neighbors.hasNext(); slot++)
                        {
                            var code = expected.get(neighbors.nextInt());
                            for (int b = 0; b < subspaces; b++)
                                assertEquals("node " + node + " slot " + slot + " byte " + b, code.get(b), codes.get(slot * subspaces + b));
                        }
                        checked++;
                    }
                }
            }
            assertEquals(600, checked); // pk 0-11, ck 0-49
        }
        finally
        {
            SAIUtil.setEnableFused(previousFused);
            SAIUtil.resetCurrentVersion();
        }
    }

    /**
     * A compressed live index's flush writes NVQ vectors centered on the mean of the memtable's raw vectors, kept as
     * they arrived, also for COSINE, whose Affine INT8 model centers unit-length vectors instead.
     */
    @Test
    public void testFlushedNvqCentersOnMeanOfVectors()
    {
        Assume.assumeFalse(kind.equals("fp"));
        SAIUtil.setEnableNVQ(true);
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
     * delete took vectors out: none removed, one, a mix (the running mean in reverse), one fewer removed than kept (the
     * last split computed in reverse), as many removed as kept, a mix removing most, and all but one (averaged directly).
     */
    @Test
    public void testFlushedNvqCentersOnWrittenVectors()
    {
        Assume.assumeFalse(kind.equals("fp"));
        SAIUtil.setEnableNVQ(true);
        assertFlushedNvqMean(100, 0, 0, 0);
        assertFlushedNvqMean(100, 1, 0, 0);
        assertFlushedNvqMean(100, 10, 10, 10);
        assertFlushedNvqMean(99, 49, 0, 0);
        assertFlushedNvqMean(100, 50, 0, 0);
        assertFlushedNvqMean(100, 30, 30, 30);
        assertFlushedNvqMean(100, 99, 0, 0);
    }

    /**
     * Writes {@code count} rows with distinct vectors to a new table, the last {@code partitionRows} in a partition of
     * their own, then deletes {@code deletes} rows, overwrites {@code overwrites} more and deletes that partition,
     * flushes, and checks the segment's NVQ mean against the rows written.
     */
    private void assertFlushedNvqMean(int count, int deletes, int overwrites, int partitionRows)
    {
        rows.clear();
        createVectorTable("cosine");
        for (int ck = 0; ck < count; ck++)
            write(ck < count - partitionRows ? 0 : 1, ck, randomVector());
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
        assertMean(expected, searcher.graph.nvqMean());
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
        assertNotNull(actual);
        for (int d = 0; d < expected.length; d++)
            assertEquals(expected[d], actual.get(d), 1e-4f);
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
        Assume.assumeTrue(liveIndex.equals("aint8-trie"));
        createVectorTable("cosine");
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        IndexContext context = sai.getIndexContext();
        long older = context.nextLiveIndexSequence();
        long newer = context.nextLiveIndexSequence();
        Object olderModel = new Object(), newerModel = new Object(), newestModel = new Object();
        context.setLiveIndexModel(newerModel, newer);
        context.setLiveIndexModel(olderModel, older);
        assertSame(newerModel, context.getLiveIndexModel());
        context.setLiveIndexModel(newestModel, context.nextLiveIndexSequence());
        assertSame(newestModel, context.getLiveIndexModel());

        int flushes = 1000;
        long[] sequences = new long[flushes];
        Object[] models = new Object[flushes];
        for (int i = 0; i < flushes; i++)
        {
            sequences[i] = context.nextLiveIndexSequence();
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
                        context.setLiveIndexModel(models[i], sequences[i]);
                }));
            }
            for (Future<?> f : futures)
                f.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            flushers.shutdownNow();
        }
        assertSame(models[flushes - 1], context.getLiveIndexModel());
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
        Assume.assumeTrue(liveIndex.equals("aint8-trie"));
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
            assertTrue(queued.isLiveIndexTraining());

            dropIndex("DROP INDEX %s." + index);
            flush();
            assertFalse(queued.isLiveIndexTraining());
        }
        finally
        {
            training.countDown();
        }
    }

    /**
     * A write racing a drop can register a memtable index after the drop closed the others; that index's live index is
     * closed too.
     */
    @Test
    public void testDropIndexRacingWrite() throws Throwable
    {
        Assume.assumeTrue(liveIndex.equals("aint8-trie"));
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, PRIMARY KEY(pk, ck)) WITH memtable = 'trie'");
        String index = createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        Injections.Barrier indexing = Injections.newBarrier("pause_indexing", 2, false)
                                                .add(InvokePointBuilder.newInvokePoint().onClass(IndexContext.class).onMethod("index").atEntry())
                                                .build();
        Injections.Counter invalidated = Injections.newCounter("index_invalidated")
                                                   .add(InvokePointBuilder.newInvokePoint().onClass(IndexContext.class).onMethod("invalidate").atExit())
                                                   .build();
        Injections.Counter closed = Injections.newCounter("live_index_closed")
                                              .add(InvokePointBuilder.newInvokePoint().onClass(VectorMemtableIndex.class).onMethod("closeLiveIndex").atEntry())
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
     * A cold index is a graph searched with exact scores: a search visits part of it, and radius searches find their
     * rows.
     */
    @Test
    public void testColdIndexSearch()
    {
        Assume.assumeTrue(liveIndex.equals("aint8-cold-trie"));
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

        // radius searches on a cold index: no row outside the radius, by the distance SAI filters with, and recall at
        // GeoDistanceAccuracyTest's bar
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 2>) WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "euclidean"), false);
        List<float[]> points = new ArrayList<>();
        for (int pk = 0; pk < 2000; pk++)
        {
            points.add(new float[]{ 39 + 2 * random.nextFloat(), -75 + 2 * random.nextFloat() });
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(points.get(pk)));
        }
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
        assertTrue("recall " + recall / queries, recall / queries > 0.85);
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
                assertEquals(liveIndex + " " + similarity + " partition query " + q,
                             expected(partition, similarity, query, 5), keys(partitionResult));

                int s = random.nextInt(50);
                Map<Key, float[]> selected = rows.entrySet().stream().filter(e -> filtered.get(e.getKey()) == s)
                                                 .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
                var filteredResult = execute("SELECT pk, ck FROM %s WHERE s = ? ORDER BY v ANN OF ? LIMIT 10",
                                             s, vector(query));
                assertEquals(liveIndex + " " + similarity + " filtered query " + q,
                             expected(selected, similarity, query, 10), keys(filteredResult));
            }
            assertEquals(liveIndex + " " + similarity, searches, metrics.annGraphSearches.getCount());
            assertTrue(liveIndex + " " + similarity, metrics.bruteForceNodesReranked.getCount() > reranked);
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
            assertEquals(liveIndex + " radius query " + q, expected, found);
        }
        assertEquals(liveIndex, searches, metrics.annGraphSearches.getCount());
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
        // live indexes that train in the background grow between writes
        Assume.assumeTrue(liveIndex.equals("fp-trie") || liveIndex.equals("aint8-cold-trie"));
        createVectorTable("cosine");
        write(0, 0, randomVector());
        var allocator = ((AbstractAllocatorMemtable) getCurrentColumnFamilyStore().getCurrentMemtable()).getAllocator();
        Object graph = field(memtableIndex(), "graph");
        long charged = allocator.onHeap().owns(), measured = measureIndexHeap(graph);

        for (int pk = 1; pk <= 300; pk++)
            write(pk, 0, randomVector());
        long insertsCharged = allocator.onHeap().owns() - charged, insertsMeasured = measureIndexHeap(graph) - measured;
        assertTrue(liveIndex + ": inserts charged " + insertsCharged + " bytes for " + insertsMeasured + " of index",
                   insertsCharged >= insertsMeasured / 2 && insertsCharged <= insertsMeasured * 3 / 2);
        charged += insertsCharged;
        measured += insertsMeasured;

        for (int i = 0; i < 300; i++)
            write(1 + random.nextInt(300), 0, randomVector());
        long upsertsCharged = allocator.onHeap().owns() - charged, upsertsMeasured = measureIndexHeap(graph) - measured;
        assertEquals(liveIndex + ": upserts charged " + upsertsCharged + " bytes for " + upsertsMeasured + " of index",
                     upsertsMeasured, upsertsCharged, 0.2 * upsertsMeasured);
        charged += upsertsCharged;
        measured += upsertsMeasured;

        for (int pk = 1; pk <= 100; pk++)
        {
            execute("DELETE FROM %s WHERE pk = ? AND ck = 0", pk);
            rows.remove(new Key(pk, 0));
        }
        long deletesCharged = allocator.onHeap().owns() - charged;
        assertTrue(liveIndex + ": deletes charged " + deletesCharged + " bytes", Math.abs(deletesCharged) <= 32 * 1024);

        flush();
        Util.spinAssertEquals(liveIndex, 0L, () -> allocator.onHeap().getReclaiming(), 10, TimeUnit.SECONDS);
    }

    /** The heap of the structures a memtable index charges its memtable for, measured by walking them. */
    private static long measureIndexHeap(Object graph) throws ReflectiveOperationException
    {
        Object live = field(graph, "liveIndex");
        return ObjectSizes.measureDeep(new Object[]{ field(graph, "postingsMap"), field(graph, "postingsByOrdinal"),
                                                     field(graph, "vectorsByKey"), field(graph, "vectorValues"),
                                                     live != null ? live : field(graph, "builder") });
    }

    private static Object field(Object owner, String name) throws ReflectiveOperationException
    {
        java.lang.reflect.Field f = owner.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return f.get(owner);
    }
}
