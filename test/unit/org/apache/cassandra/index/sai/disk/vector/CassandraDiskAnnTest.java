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

package org.apache.cassandra.index.sai.disk.vector;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.quantization.CompressedVectors;
import io.github.jbellis.jvector.util.ExplicitThreadLocal;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.cql.VectorTester;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v2.V2OnDiskOrdinalsMap;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.v5.V5OnDiskOrdinalsMap;
import org.apache.cassandra.index.sai.disk.v5.V5VectorIndexSearcher;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.RebufferingInputStream;
import org.apache.cassandra.index.sai.utils.RowIdWithScore;
import org.apache.cassandra.utils.CloseableIterator;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class CassandraDiskAnnTest extends VectorTester
{
    @Test
    public void testSecondCloseDoesNotEndNextSearch()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 16>)");
        String name = createSAIIndex("v", null);
        for (int i = 0; i < 1100; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, randomVectorBoxed(16));
        flush();

        var index = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        var segment = index.getIndexContext().getView().iterator().next().getSegments().get(0);
        var graph = ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph;

        var first = search(graph);
        first.close();
        try (var next = search(graph))
        {
            first.close();
            next.next();
            // the next result needs a resume of the search
            assertTrue(next.hasNext());
        }
    }

    /**
     * Closing a segment's graph closes the searcher each thread used on it, and with it the file reader of that searcher's
     * view, from the closing thread (each thread has ended its search, so its searcher is idle).
     */
    @Test
    public void testCloseClosesEveryThreadsSearcher() throws Throwable
    {
        createIndexedTable();
        CassandraDiskAnn graph = openSecondGraph();
        ExecutorService threads = Executors.newFixedThreadPool(3);
        try
        {
            CountDownLatch searched = new CountDownLatch(3);
            CountDownLatch done = new CountDownLatch(1);
            for (int t = 0; t < 3; t++)
            {
                threads.submit(() -> {
                    // a search and two resumes (each search returns one node), closed when done, as a query does
                    int read = 0;
                    try (var results = search(graph))
                    {
                        for (; read < 3 && results.hasNext(); read++)
                            results.next();
                    }
                    assertEquals(3, read);
                    searched.countDown();
                    // stay alive, so each search keeps its own thread's searcher
                    done.await();
                    return null;
                });
            }
            assertTrue(searched.await(1, TimeUnit.MINUTES));
            List<RandomAccessReader> readers = viewReaders(graph);
            assertEquals(3, readers.size());
            for (var reader : readers)
                assertFalse(isClosed(reader));

            graph.close();
            for (var reader : readers)
                assertTrue(isClosed(reader));
            done.countDown();
        }
        finally
        {
            threads.shutdownNow();
        }
    }

    /**
     * Queries end their searches before they release a segment, so closing a segment should find every searcher idle.
     * If a searcher still has a search open, the close logs an error and leaves that searcher to its own thread, because
     * ending the search on the closing thread would race the owner ending it (both would give back its PQ query table).
     */
    @Test
    public void testCloseDuringASearchLeavesTheSearchToItsThread() throws Throwable
    {
        createIndexedTable();
        CassandraDiskAnn graph = openSecondGraph();
        assertNotNull("the segment must use PQ, so searches borrow query tables", graph.getCompressedVectors());
        Logger logger = (Logger) LoggerFactory.getLogger(GraphSearcherAccessManager.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.setContext((LoggerContext) LoggerFactory.getILoggerFactory());
        logged.start();
        logger.addAppender(logged);
        ExecutorService queryThread = Executors.newSingleThreadExecutor();
        try
        {
            var results = queryThread.submit(() -> {
                var it = search(graph);
                it.next();
                return it;
            }).get();
            RandomAccessReader reader = viewReaders(graph).get(0);

            graph.close();
            assertEquals(1, logged.list.stream().filter(e -> e.getLevel() == Level.ERROR).count());
            assertFalse("the open search's searcher must stay open", isClosed(reader));

            queryThread.submit(() -> {
                results.close();
                assertTablesAreIndependent(graph.getCompressedVectors());
                return null;
            }).get();
            reader.close();
        }
        finally
        {
            logger.detachAppender(logged);
            queryThread.shutdownNow();
        }
    }

    /**
     * Borrows several query tables at once on this thread, and checks that creating each did not change the scores of
     * the others, and that each matches a table built on a fresh thread.
     */
    private static void assertTablesAreIndependent(CompressedVectors pq) throws Exception
    {
        var vts = VectorizationProvider.getInstance().getVectorTypeSupport();
        int tables = 8, nodes = Math.min(32, pq.count());
        var queries = new ArrayList<VectorFloat<?>>();
        var functions = new ArrayList<ScoreFunction.ApproximateScoreFunction>();
        var scores = new float[tables][nodes];
        try
        {
            for (int t = 0; t < tables; t++)
            {
                queries.add(vts.createFloatVector(randomVector(16)));
                functions.add(pq.precomputedScoreFunctionFor(queries.get(t), VectorSimilarityFunction.COSINE));
                for (int n = 0; n < nodes; n++)
                    scores[t][n] = functions.get(t).similarityTo(n);
            }
            ExecutorService fresh = Executors.newSingleThreadExecutor();
            try
            {
                for (int t = 0; t < tables; t++)
                {
                    int table = t;
                    float[] reference = fresh.submit(() -> {
                        var sf = pq.precomputedScoreFunctionFor(queries.get(table), VectorSimilarityFunction.COSINE);
                        float[] r = new float[nodes];
                        for (int n = 0; n < nodes; n++)
                            r[n] = sf.similarityTo(n);
                        sf.release();
                        return r;
                    }).get();
                    for (int n = 0; n < nodes; n++)
                    {
                        assertEquals("table " + t + " changed after later tables were borrowed", scores[t][n], functions.get(t).similarityTo(n), 0f);
                        assertEquals("table " + t + " differs from a fresh thread's", reference[n], scores[t][n], 0f);
                    }
                }
            }
            finally
            {
                fresh.shutdownNow();
            }
        }
        finally
        {
            functions.forEach(ScoreFunction::release);
        }
    }

    private String indexName;

    private void createIndexedTable()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 16>)");
        indexName = createSAIIndex("v", null);
        for (int i = 0; i < 1100; i++) // enough rows for the flush to train PQ
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, randomVectorBoxed(16));
        flush();
    }

    /**
     * Opens a second CassandraDiskAnn, owned by the test, on the flushed segment: it shares the segment's files (through
     * shared copies of their handles), so the test can close it without touching the index's own.
     */
    private CassandraDiskAnn openSecondGraph() throws Exception
    {
        var index = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(indexName);
        Segment segment = index.getIndexContext().getView().iterator().next().getSegments().get(0);
        var searcher = segment.getIndexSearcher();
        Field indexFiles = IndexSearcher.class.getDeclaredField("indexFiles");
        indexFiles.setAccessible(true);
        return new CassandraDiskAnn(segment.sstableContext, segment.metadata, (PerIndexFiles) indexFiles.get(searcher),
                                    index.getIndexContext(),
                                    searcher instanceof V5VectorIndexSearcher ? V5OnDiskOrdinalsMap::new : V2OnDiskOrdinalsMap::new);
    }

    /** The file reader of the view of each thread's searcher on this graph. */
    @SuppressWarnings("unchecked")
    private static List<RandomAccessReader> viewReaders(CassandraDiskAnn graph) throws Exception
    {
        var searchers = (ExplicitThreadLocal<GraphSearcherAccessManager>) field(CassandraDiskAnn.class, "searchers").get(graph);
        var perThread = (Map<Long, GraphSearcherAccessManager>) field(ExplicitThreadLocal.class, "map").get(searchers);
        var readers = new ArrayList<RandomAccessReader>();
        for (var manager : perThread.values())
        {
            var searcher = (GraphSearcher) field(GraphSearcherAccessManager.class, "searcher").get(manager);
            var view = (OnDiskGraphIndex.View) field(GraphSearcher.class, "view").get(searcher);
            readers.add((RandomAccessReader) field(OnDiskGraphIndex.View.class, "reader").get(view));
        }
        return readers;
    }

    /** A Cassandra reader drops its buffer when it closes. */
    private static boolean isClosed(RandomAccessReader reader) throws Exception
    {
        return field(RebufferingInputStream.class, "buffer").get(reader) == null;
    }

    private static Field field(Class<?> type, String name) throws NoSuchFieldException
    {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private CloseableIterator<RowIdWithScore> search(CassandraDiskAnn graph)
    {
        var query = VectorizationProvider.getInstance().getVectorTypeSupport().createFloatVector(randomVector(16));
        return graph.search(query, 1, 10, Float.NEGATIVE_INFINITY, false, Bits.ALL, new QueryContext(), visited -> {});
    }
}
