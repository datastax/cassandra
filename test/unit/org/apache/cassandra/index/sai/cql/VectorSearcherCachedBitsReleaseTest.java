/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.cql;

import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import io.github.jbellis.jvector.util.ExplicitThreadLocal;
import io.github.jbellis.jvector.util.SparseBits;
import io.netty.util.concurrent.FastThreadLocalThread;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.ObjectSizes;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * {@link V2VectorIndexSearcher} caches a {@link SparseBits} per thread for restricted ANN searches. The cache is a
 * per-instance {@link ThreadLocal}, so each value lives in the searching thread's {@code ThreadLocalMap} rather than
 * in the searcher, and closing the searcher does not release it. On a long-lived request thread the bitset stays
 * reachable after its segment has been compacted away, until that thread's map happens to clean up stale entries.
 * <p>
 * This test runs a key-range-restricted ANN search of each segment on a long-lived thread (which goes through
 * {@code bitSetForSearch()}), compacts so the searchers that served it are released, and checks that the bitsets
 * they handed to that thread can be garbage collected. The segments are searched directly rather than through CQL,
 * because CQL reads run on whichever ReadStage worker picks them up, and the test needs to inspect the thread that
 * did the search.
 */
public class VectorSearcherCachedBitsReleaseTest extends VectorTester
{
    private static final int DIMENSION = 8;
    private static final int DISTINCT_VECTORS = 200;
    private static final long RELEASE_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(30);

    private ExecutorService requestThread;

    @Before
    public void setupRequestThread()
    {
        // a single long-lived FastThreadLocalThread, like an SEP worker
        requestThread = Executors.newSingleThreadExecutor(r -> new FastThreadLocalThread(r, "request-thread"));
    }

    @After
    public void shutdownRequestThread() throws InterruptedException
    {
        requestThread.shutdownNow();
        requestThread.awaitTermination(10, TimeUnit.SECONDS);
    }

    @Test
    public void testCachedBitsReleasedWhenSearcherIsReleased() throws Throwable
    {
        // never brute force, so the restricted search builds a bitset of the ordinals in range
        setMaxBruteForceRows(0);

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + DIMENSION + ">)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        IndexContext indexContext = indexContext(indexName);
        waitForTableIndexesQueryable();

        // two sstables, each with every vector written to two rows. Rows sharing a vector make the ordinals view
        // one-to-many; the one-to-one view builds its range bits without using the cached bitset.
        int pk = 0;
        for (int sstable = 0; sstable < 2; sstable++)
        {
            for (int i = 0; i < DISTINCT_VECTORS; i++)
            {
                var v = vector(randomVector(DIMENSION));
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk++, v);
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk++, v);
            }
            flush();
        }

        List<Segment> segments = vectorSegments(indexContext);
        assertTrue("expected a vector segment for each sstable, found " + segments.size(), segments.size() >= 2);

        // the equivalent of "WHERE token(pk) < 0 ORDER BY v ANN OF ? LIMIT 10"
        VectorType<Float> vectorType = VectorType.getInstance(FloatType.instance, DIMENSION);
        Orderer orderer = new Orderer(indexContext, Operator.ANN, vectorType.decompose(vector(randomVector(DIMENSION))), ANNOptions.NONE);
        Range<PartitionPosition> keyRange = new Range<>(Murmur3Partitioner.instance.getMinimumToken().minKeyBound(),
                                                        new Murmur3Partitioner.LongToken(0).minKeyBound());

        // search on the request thread; a token range covering part of each segment takes the restricted graph-search
        // path, which calls bitSetForSearch() and caches the bitset on this thread
        List<WeakReference<SparseBits>> cachedBits = requestThread.submit(() -> {
            List<WeakReference<SparseBits>> refs = new ArrayList<>();
            for (Segment segment : segments)
            {
                try (var results = segment.orderBy(orderer, null, keyRange, new QueryContext(), 10))
                {
                    results.forEachRemaining(r -> {});
                }

                SparseBits bits = cachedBitsOnCurrentThread((V2VectorIndexSearcher) segment.getIndexSearcher());
                assertTrue("the query did not populate the cached bitset; the restricted search path was not taken",
                           bits.cardinality() > 0);
                refs.add(new WeakReference<>(bits));
            }
            return refs;
        }).get();

        // compact the two sstables into one, so the searchers that served the search are closed and released
        segments.clear();
        compact();

        int retained = 0;
        long deadline = System.currentTimeMillis() + RELEASE_TIMEOUT_MS;
        while (System.currentTimeMillis() < deadline)
        {
            System.gc();
            retained = (int) cachedBits.stream().filter(ref -> ref.get() != null).count();
            if (retained == 0)
                break;
            Thread.sleep(100);
        }

        // the heap still held by the bitsets that survived, none of which any memory tracking accounts for
        long retainedBytes = 0;
        for (WeakReference<SparseBits> ref : cachedBits)
        {
            SparseBits bits = ref.get();
            if (bits != null)
                retainedBytes += ObjectSizes.measureDeep(bits);
        }

        // the request thread must still be alive: a dead thread's ThreadLocalMap is freed along with the thread
        assertFalse("the request thread terminated, so the check proves nothing", requestThread.isTerminated());
        assertTrue(String.format("%d of %d cached bitsets are still reachable after their searchers were released, " +
                                 "holding %s (%d bytes) of untracked heap",
                                 retained, cachedBits.size(), FBUtilities.prettyPrintMemory(retainedBytes), retainedBytes),
                   retained == 0);
    }

    private IndexContext indexContext(String indexName)
    {
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().getIndexManager().getIndexByName(indexName);
        return sai.getIndexContext();
    }

    private static List<Segment> vectorSegments(IndexContext indexContext)
    {
        List<Segment> segments = new ArrayList<>();
        for (var sstableIndex : indexContext.getView().getIndexes())
            for (Segment segment : sstableIndex.getSegments())
                if (segment.getIndexSearcher() instanceof V2VectorIndexSearcher)
                    segments.add(segment);
        return segments;
    }

    /**
     * Returns the searcher's cached bitset for the calling thread. Handles both {@link ThreadLocal} (current code) and
     * {@link ExplicitThreadLocal} (proposed fix), so the test runs unchanged against either.
     */
    private static SparseBits cachedBitsOnCurrentThread(V2VectorIndexSearcher searcher) throws ReflectiveOperationException
    {
        Field field = V2VectorIndexSearcher.class.getDeclaredField("cachedBits");
        field.setAccessible(true);
        Object cache = field.get(searcher);
        if (cache instanceof ThreadLocal)
            return (SparseBits) ((ThreadLocal<?>) cache).get();
        return (SparseBits) ((ExplicitThreadLocal<?>) cache).get();
    }
}
