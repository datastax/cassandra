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
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.Test;
import org.junit.runners.Parameterized;

import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.OnDiskParallelGraphIndexWriter;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.Util;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.io.sstable.SSTableReadsListener;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph.MIN_PQ_ROWS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Writes vector indexes at memtable flush ({@code cassandra.sai.vector.flush.encode_and_write_graph_in_parallel.enabled})
 * and at index build and compaction from sstables
 * ({@code cassandra.sai.vector.compaction.encode_and_write_graph_in_parallel.enabled}) with both the sequential and the
 * parallel graph writer, the other setting set the opposite way, and checks that the setting chose the writer and that
 * each writer's segment holds every row's vector at its ordinal, has the expected features and reaches a reasonable
 * recall. The "with holes" tests add rows without a vector, rows sharing a vector, overwrites and deletes, which leave
 * new ordinals with no vector (holes) that both writers must write as placeholders.
 */
public class VectorParallelFlushTest extends VectorTester.Versioned
{
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();
    private static final int DIMENSION = 16;
    private static final int ROWS = MIN_PQ_ROWS + 500; // enough for the flush to train PQ
    private static final int ROWS_WITH_HOLES = 2 * MIN_PQ_ROWS; // still enough distinct vectors to train PQ
    // compaction's settings are not set in tests: 0 threads (all available processors) and heap buffers
    private static final int COMPACTION_THREADS = 0;

    @Parameterized.Parameter(3)
    public boolean enableHierarchy;

    @Parameterized.Parameters(name = "version={0} enableNVQ={1} enableFused={2} enableHierarchy={3}")
    public static Collection<Object[]> data()
    {
        // FusedPQ requires the hierarchical graph, so it is tested only with hierarchy
        var data = new ArrayList<Object[]>();
        for (Object[] params : Versioned.data(v -> true))
        {
            data.add(new Object[]{ params[0], params[1], params[2], true });
            if (!(boolean) params[2])
                data.add(new Object[]{ params[0], params[1], params[2], false });
        }
        return data;
    }

    @Test
    public void testFlush()
    {
        testFlush(false);
    }

    @Test
    public void testFlushWithHoles()
    {
        testFlush(true);
    }

    @Test
    public void testIndexBuild()
    {
        testIndexBuild(false);
    }

    @Test
    public void testIndexBuildWithHoles()
    {
        testIndexBuild(true);
    }

    /**
     * A compaction writes a graph built from sstables, so it uses compaction's setting, not the flush setting.
     */
    @Test
    public void testCompaction()
    {
        for (boolean parallel : new boolean[]{ false, true })
        {
            SAIUtil.setParallelEncodingWriting(parallel);
            SAIUtil.setParallelFlushWriting(!parallel);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + DIMENSION + ">)");
            String indexName = createVectorIndex("%s", "v", Map.of(), enableHierarchy);
            disableCompaction();
            var vectors = new ArrayList<float[]>(2 * ROWS);
            for (int sstable = 0; sstable < 2; sstable++)
            {
                for (int pk = sstable * ROWS; pk < (sstable + 1) * ROWS; pk++)
                {
                    float[] v = randomVector(DIMENSION);
                    vectors.add(v);
                    execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(v));
                }
                flush();
            }
            CassandraOnHeapGraph.lastGraphWriterClass = null;
            long poolTasks = CassandraOnHeapGraph.parallelFlushWriterPool().getCompletedTaskCount();
            compact();
            assertWriter(parallel, COMPACTION_THREADS, false);
            // a compaction never runs on the shared flush pool
            assertEquals(poolTasks, CassandraOnHeapGraph.parallelFlushWriterPool().getCompletedTaskCount());

            validateSegment(indexName, JVectorVersionUtil.shouldWriteNVQ(DIMENSION, version), parallel, false);
            validateRecall(vectors, parallel);
        }
    }

    /**
     * The "with holes" flush case also covers the flush-specific buffer setting (direct buffers); the others use the
     * default.
     */
    private static WithProperties flushWriterSettings(boolean flushSpecific)
    {
        WithProperties properties = new WithProperties();
        return flushSpecific
               ? properties.set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, true)
               : properties.clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS);
    }

    private void testFlush(boolean withHoles)
    {
        for (boolean parallel : new boolean[]{ false, true })
        {
            SAIUtil.setParallelFlushWriting(parallel);
            SAIUtil.setParallelEncodingWriting(!parallel);
            try (WithProperties properties = flushWriterSettings(withHoles))
            {
                createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + DIMENSION + ">)");
                String indexName = createVectorIndex("%s", "v", Map.of(), enableHierarchy);
                disableCompaction();
                List<float[]> vectors = withHoles ? insertRowsWithHoles() : insertRows();
                CassandraOnHeapGraph.lastGraphWriterClass = null;
                long poolTasks = CassandraOnHeapGraph.parallelFlushWriterPool().getCompletedTaskCount();
                flush();
                // the flush threads are the shared pool's, fixed when it is first used, so only the buffer type is checked
                assertWriter(parallel, null, withHoles);

                // only the parallel writer runs on the shared flush pool; a pool counts a task shortly after it ends
                if (parallel)
                    Util.spinAssertEquals(true, () -> CassandraOnHeapGraph.parallelFlushWriterPool().getCompletedTaskCount() > poolTasks, 10);
                else
                    assertEquals(poolTasks, CassandraOnHeapGraph.parallelFlushWriterPool().getCompletedTaskCount());

                // a memtable index writes NVQ at flush only when it built its graph with compressed codes, keeping the
                // mean NVQ centers on
                validateSegment(indexName, JVectorVersionUtil.shouldWriteNVQ(DIMENSION, version)
                                           && CassandraOnHeapGraph.usesCompressedLiveIndex(version), parallel, withHoles);
                validateRecall(vectors, parallel);
            }
        }
    }

    /**
     * An index build writes a graph built from sstables, so it uses compaction's setting, not the flush setting.
     */
    private void testIndexBuild(boolean withHoles)
    {
        for (boolean parallel : new boolean[]{ false, true })
        {
            SAIUtil.setParallelEncodingWriting(parallel);
            SAIUtil.setParallelFlushWriting(!parallel);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + DIMENSION + ">)");
            disableCompaction();
            List<float[]> vectors = withHoles ? insertRowsWithHoles() : insertRows();
            flush();
            CassandraOnHeapGraph.lastGraphWriterClass = null;
            long poolTasks = CassandraOnHeapGraph.parallelFlushWriterPool().getCompletedTaskCount();
            String indexName = createVectorIndex("%s", "v", Map.of(), enableHierarchy);
            assertWriter(parallel, COMPACTION_THREADS, false);

            // a graph built from sstables never runs on the shared flush pool
            assertEquals(poolTasks, CassandraOnHeapGraph.parallelFlushWriterPool().getCompletedTaskCount());

            validateSegment(indexName, JVectorVersionUtil.shouldWriteNVQ(DIMENSION, version), parallel, withHoles);
            validateRecall(vectors, parallel);
        }
    }

    /**
     * Checks that the last segment was written with the parallel writer if {@code parallel}, else the sequential one,
     * and that the parallel writer got the given thread count (unless null) and buffer type.
     */
    private static void assertWriter(boolean parallel, Integer threads, boolean directBuffers)
    {
        assertEquals(parallel ? OnDiskParallelGraphIndexWriter.class : OnDiskGraphIndexWriter.class, CassandraOnHeapGraph.lastGraphWriterClass);
        if (!parallel)
            return;
        if (threads != null)
            assertEquals(threads.intValue(), CassandraOnHeapGraph.lastParallelWriterThreads);
        assertEquals(directBuffers, CassandraOnHeapGraph.lastParallelWriterDirectBuffers);
    }

    private List<float[]> insertRows()
    {
        var vectors = new ArrayList<float[]>(ROWS);
        for (int pk = 0; pk < ROWS; pk++)
        {
            float[] v = randomVector(DIMENSION);
            vectors.add(v);
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(v));
        }
        return vectors;
    }

    /**
     * Inserts rows without a vector, rows sharing the previous row's vector, then overwrites and deletes some rows, and
     * returns the vectors left in the table.
     */
    private List<float[]> insertRowsWithHoles()
    {
        var vectors = new HashMap<Integer, float[]>();
        for (int pk = 0; pk < ROWS_WITH_HOLES; pk++)
        {
            if (pk % 13 == 0)
            {
                execute("INSERT INTO %s (pk) VALUES (?)", pk); // a row without a vector
                continue;
            }
            float[] previous = vectors.get(pk - 1);
            float[] v = pk % 10 == 0 && previous != null ? previous : randomVector(DIMENSION);
            vectors.put(pk, v);
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(v));
        }
        for (int pk = 0; pk < ROWS_WITH_HOLES; pk++)
        {
            if (pk % 17 == 0 && vectors.containsKey(pk))
            {
                float[] v = randomVector(DIMENSION);
                vectors.put(pk, v);
                execute("UPDATE %s SET v = ? WHERE pk = ?", vector(v), pk);
            }
            else if (pk % 19 == 0)
            {
                vectors.remove(pk);
                execute("DELETE FROM %s WHERE pk = ?", pk);
            }
        }
        return new ArrayList<>(vectors.values());
    }

    /**
     * Checks that the table's one segment holds each row's vector at the row's ordinal, that rows without a vector have
     * no ordinal, and that it was written with NVQ and FusedPQ as configured. With holes, also checks that the segment
     * has rows without a vector and rows sharing an ordinal, so the writers wrote placeholders for missing ordinals.
     */
    private void validateSegment(String indexName, boolean expectNVQ, boolean parallel, boolean withHoles)
    {
        var sai = (StorageAttachedIndex) Keyspace.open(KEYSPACE).getColumnFamilyStore(currentTable()).getIndexManager().getIndexByName(indexName);
        var indexes = sai.getIndexContext().getView().getIndexes();
        assertEquals(1, indexes.size());
        var index = indexes.iterator().next();
        assertEquals(1, index.getSegments().size());
        var segment = index.getSegments().get(0);
        var searcher = (V2VectorIndexSearcher) segment.getIndexSearcher();

        String writer = parallel ? "parallel writer" : "sequential writer";
        assertEquals(writer, expectNVQ, searcher.graph.usesNVQ());
        assertEquals(writer, VectorCompression.CompressionType.PRODUCT_QUANTIZATION, searcher.graph.getCompression().type);
        // FusedPQ keeps the codes in the graph rather than in a separate PQ component
        if (ENABLE_FUSED && JVectorVersionUtil.shouldWriteFused(version))
            assertNull(writer, searcher.graph.getCompressedVectors());
        else
            assertNotNull(writer, searcher.graph.getCompressedVectors());

        var columnMetadata = sai.getIndexContext().getDefinition();
        var columnFilter = ColumnFilter.selection(RegularAndStaticColumns.of(columnMetadata));
        // NVQ stores an approximation of each vector, so its scores are compared with a looser tolerance
        float tolerance = expectNVQ ? 0.01f : 0.001f;
        int rowsWithoutVector = 0;
        var rowsPerOrdinal = new HashMap<Integer, Integer>();
        try (var view = searcher.graph.getView();
             var ordinalsView = searcher.graph.getOrdinalsView();
             var pkm = segment.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap())
        {
            for (long i = segment.metadata.minSSTableRowId; i <= segment.metadata.maxSSTableRowId; i++)
            {
                var primaryKey = pkm.primaryKeyFromRowId(i);
                try (var rows = segment.sstableContext.sstable().rowIterator(primaryKey.partitionKey(), Slices.ALL, columnFilter, false, SSTableReadsListener.NOOP_LISTENER))
                {
                    var cell = rows.hasNext() ? ((Row) rows.next()).getCell(columnMetadata) : null;
                    int ordinal = ordinalsView.getOrdinalForRowId(Math.toIntExact(i - segment.metadata.segmentRowIdOffset));
                    if (cell == null)
                    {
                        assertTrue(writer + ", row " + i + " has no vector but ordinal " + ordinal, ordinal < 0);
                        rowsWithoutVector++;
                        continue;
                    }
                    rowsPerOrdinal.merge(ordinal, 1, Integer::sum);
                    float[] vector = ((VectorType<?>) columnMetadata.type).composeAsFloat(cell.buffer());
                    // compared with cosine to ignore magnitude
                    float similarity = view.rerankerFor(vts.createFloatVector(vector), VectorSimilarityFunction.COSINE).similarityTo(ordinal);
                    assertEquals(writer + ", row " + i, 1.0f, similarity, tolerance);
                }
            }
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }

        if (withHoles)
        {
            assertTrue(writer + ": expected rows without a vector", rowsWithoutVector > 0);
            assertTrue(writer + ": expected rows sharing an ordinal", rowsPerOrdinal.values().stream().anyMatch(n -> n > 1));
        }
    }

    /**
     * Checks that ANN results reach a reasonable recall against brute force.
     */
    private void validateRecall(List<float[]> vectors, boolean parallel)
    {
        double recall = 0;
        int queries = 10;
        for (int i = 0; i < queries; i++)
        {
            float[] q = randomVector(DIMENSION);
            var result = execute("SELECT v FROM %s ORDER BY v ANN OF ? LIMIT 10", vector(q));
            var ann = result.stream()
                            .map(row -> {
                                var list = row.getVector("v", FloatType.instance, DIMENSION);
                                float[] v = new float[DIMENSION];
                                for (int d = 0; d < DIMENSION; d++)
                                    v[d] = list.get(d);
                                return v;
                            })
                            .collect(Collectors.toList());
            recall += computeRecall(vectors, q, ann, VectorSimilarityFunction.COSINE);
        }
        recall /= queries;
        assertTrue((parallel ? "parallel" : "sequential") + " writer recall " + recall, recall >= 0.9);
    }
}
