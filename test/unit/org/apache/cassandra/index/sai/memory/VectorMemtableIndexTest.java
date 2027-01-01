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

package org.apache.cassandra.index.sai.memory;

import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.cql.VectorTester;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.ConcurrentVectorValues;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.MockSchema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.awaitility.Awaitility;

import static org.apache.cassandra.config.CassandraRelevantProperties.MEMTABLE_SHARD_COUNT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class VectorMemtableIndexTest extends SAITester
{
    private static final Injections.Counter indexSearchCounter = Injections.newCounter("IndexSearchCounter")
                                                                           .add(InvokePointBuilder.newInvokePoint()
                                                                                                  .onClass(TrieMemoryIndex.class)
                                                                                                  .onMethod("search"))
                                                                           .build();
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();

    private ColumnFamilyStore cfs;
    private IndexContext indexContext;
    private VectorMemtableIndex memtableIndex;
    private IPartitioner partitioner;
    private Map<DecoratedKey, Integer> keyMap;
    private Map<Integer, ByteBuffer> rowMap;
    private int dimensionCount;

    @BeforeClass
    public static void setShardCount()
    {
        MEMTABLE_SHARD_COUNT.setInt(8);
    }

    @Before
    public void setup() throws Throwable
    {
        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        metadata.updateNormalTokens(BootStrapper.getRandomTokens(metadata, 10), FBUtilities.getBroadcastAddressAndPort());

        TableMetadata tableMetadata = TableMetadata.builder("ks", "tb")
                                                   .addPartitionKeyColumn("pk", Int32Type.instance)
                                                   .addRegularColumn("val", Int32Type.instance)
                                                   .build();
        cfs = MockSchema.newCFS(tableMetadata);
        partitioner = cfs.getPartitioner();
        dimensionCount = getRandom().nextIntBetween(2, 2048);
        indexContext = SAITester.createIndexContext("index", VectorType.getInstance(FloatType.instance, dimensionCount), cfs);
        indexSearchCounter.reset();
        keyMap = new ConcurrentSkipListMap<>();
        rowMap = new ConcurrentHashMap<>();

        Injections.inject(indexSearchCounter);
    }

    @Test
    public void randomQueryTest()
    {
        var memtable = cfs.getCurrentMemtable();
        memtableIndex = new VectorMemtableIndex(indexContext, memtable, indexContext.version());

        // insert rows
        int rowCount = ThreadLocalRandom.current().nextInt(1000, 5000);
        IntStream.range(0, rowCount).parallel().forEach(i ->
        {
            var value = randomVectorSerialized();
            while (true)
            {
                var pk = ThreadLocalRandom.current().nextInt(0, 10000);
                if (rowMap.putIfAbsent(pk, value) == null)
                {
                    addRow(pk, value);
                    break;
                }
            }
        });
        memtableIndex.cleanup();
        // master list of (random) keys inserted
        List<DecoratedKey> keys = new ArrayList<>(keyMap.keySet());

        // execute queries both with and without brute force enabled
        validate(keys, 1.0, 1.0);
        // In scenarios where we have 5 or fewer vectors, brute force is always going to be used,
        // so we do that here.
        VectorTester.setMaxBruteForceRows(5);
        // For these tests, we will push some queries that would typically go the brute force path to the graph path.
        // This comes at the cost of some recall, which is why we only assert 50% recall on the individual queries
        // and 90% recall on the overall test.
        validate(keys, 0.5, 0.9);
    }

    private void validate(List<DecoratedKey> keys, double expectedIndividualQueryRecall, double expectedRecall)
    {
        var actualVectorsReturned = new AtomicInteger();
        var expectedVectorsReturned = new AtomicInteger();
        IntStream.range(0, 1_000).parallel().forEach(i ->
        {
            var orderer = randomVectorOrderer();
            AbstractBounds<PartitionPosition> keyRange = generateRandomBounds(keys);
            // compute keys in range of the bounds
            Set<Integer> keysInRange = keys.stream().filter(keyRange::contains)
                                           .map(k -> Int32Type.instance.compose(k.getKey()))
                                           .collect(Collectors.toSet());

            Set<Integer> foundKeys = new HashSet<>();
            int limit = getRandom().nextIntBetween(1, 100);

            long expectedResults = Math.min(limit, keysInRange.size());

            // execute the random ANN expression, and check that we get back as many keys as we asked for
            var iterators = memtableIndex.orderBy(new QueryContext(), orderer, null, keyRange, limit);
            assertEquals(1, iterators.size());
            try (var iterator = iterators.get(0))
            {
                PrimaryKeyWithScore lastKey = null;
                while (iterator.hasNext() && foundKeys.size() < expectedResults)
                {
                    PrimaryKeyWithScore primaryKeyWithScore = (PrimaryKeyWithScore) iterator.next();
                    if (lastKey != null)
                        // This assertion only holds true as long as we query at most the expectedNumResults.
                        // Once we query deeper, we might get a key with a higher score than the last key.
                        // This is a direct consequence of the approximate part of ANN.
                        // Note that PrimaryKeyWithScore is flipped to descending order, so we use >= here.
                        assertTrue("Returned keys are not ordered by score", primaryKeyWithScore.compareTo(lastKey) >= 0);
                    lastKey = primaryKeyWithScore;
                    int key = Int32Type.instance.compose(primaryKeyWithScore.partitionKey().getKey());
                    assertFalse(foundKeys.contains(key));

                    assertTrue(keyRange.contains(primaryKeyWithScore.partitionKey()));
                    assertTrue(rowMap.containsKey(key));
                    foundKeys.add(key);
                }
                // Note that we weight each result evenly instead of each query evenly.
                actualVectorsReturned.addAndGet(foundKeys.size());
                expectedVectorsReturned.addAndGet((int) expectedResults);
                if (foundKeys.size() < expectedResults)
                    assertTrue("Expected at least " + expectedResults + " results but got " + foundKeys.size(),
                               foundKeys.size() >= expectedResults * expectedIndividualQueryRecall);
            }
        });
        assertTrue("Expected at least " + expectedVectorsReturned + " results but got " + actualVectorsReturned,
                   actualVectorsReturned.get() >= expectedVectorsReturned.get() * expectedRecall);
    }

    /** An upsert that adds a new vector charges the memtable for what the index grew by, as an insert does. */
    @Test
    public void testUpsertChargesMemtable()
    {
        var memtable = cfs.getCurrentMemtable();
        memtableIndex = new VectorMemtableIndex(indexContext, memtable, indexContext.version());
        ByteBuffer oldValue = randomVectorSerialized();
        addRow(0, oldValue);
        var onHeap = ((AbstractAllocatorMemtable) memtable).getAllocator().onHeap();
        long before = onHeap.owns();
        DecoratedKey key = makeKey(cfs.metadata(), 0);
        memtableIndex.update(key, Clustering.EMPTY, oldValue, randomVectorSerialized(), memtable, new OpOrder().start());
        assertTrue("an upsert charged " + (onHeap.owns() - before) + " bytes", onHeap.owns() > before);
    }

    /**
     * A search that runs before the graph's first insert has set its entry node returns no rows, also when it is resumed,
     * instead of failing.
     */
    @Test
    public void testSearchBeforeFirstInsertCompletes() throws ReflectiveOperationException
    {
        var graph = new CassandraOnHeapGraph<PrimaryKey>(indexContext, true, cfs.getCurrentMemtable());
        // the vector is stored, but the graph node that would become the entry node is not added yet
        Field vectorValues = CassandraOnHeapGraph.class.getDeclaredField("vectorValues");
        vectorValues.setAccessible(true);
        ((ConcurrentVectorValues) vectorValues.get(graph)).add(0, vts.createFloatVector(randomVector(dimensionCount)));
        try (var results = graph.search(new QueryContext(), vts.createFloatVector(randomVector(dimensionCount)),
                                        10, 10, Float.NEGATIVE_INFINITY, false, Bits.ALL))
        {
            assertFalse(results.hasNext());
        }
    }

    /**
     * A search finds all the vectors that several threads have added to an empty graph.
     */
    @Test
    public void testConcurrentFirstInserts() throws Exception
    {
        int writers = 4;
        int vectors = 100;
        IndexContext euclidean = new IndexContext(cfs.getKeyspaceName(), cfs.getTableName(), cfs.metadata().id, Int32Type.instance, new ClusteringComparator(),
                                                  ColumnMetadata.regularColumn("ks", "tb", "val", VectorType.getInstance(FloatType.instance, 2)), IndexTarget.Type.SIMPLE,
                                                  IndexMetadata.fromSchemaMetadata("index", IndexMetadata.Kind.CUSTOM, Map.of("similarity_function", "euclidean")), cfs);
        List<ByteBuffer> line = new ArrayList<>();
        for (int i = 0; i < vectors; i++)
            line.add(VectorType.getInstance(FloatType.instance, 2).getSerializer().serializeFloatArray(new float[]{ 1000 + i, 1 }));
        ExecutorService executor = Executors.newFixedThreadPool(writers);
        try
        {
            for (int round = 0; round < 300; round++)
            {
                Collections.shuffle(line, getRandom().getRandom());
                var graph = new CassandraOnHeapGraph<Integer>(euclidean, true, cfs.getCurrentMemtable());
                CyclicBarrier start = new CyclicBarrier(writers);
                List<Future<?>> adding = new ArrayList<>();
                for (int w = 0; w < writers; w++)
                {
                    int first = w;
                    adding.add(executor.submit(() -> {
                        start.await();
                        for (int i = first; i < vectors; i += writers)
                            graph.add(line.get(i), i);
                        return null;
                    }));
                }
                for (Future<?> f : adding)
                    f.get();

                int found = 0;
                try (var results = graph.search(new QueryContext(), vts.createFloatVector(new float[]{ 1, 1 }),
                                                vectors, vectors, Float.NEGATIVE_INFINITY, false, Bits.ALL))
                {
                    for (; results.hasNext(); results.next())
                        found++;
                }
                assertEquals("round " + round, vectors, found);
            }
        }
        finally
        {
            executor.shutdown();
        }
    }

    @Test
    public void releasedGraphIsNotPinnedBySearchThreads() throws Exception
    {
        // search from a thread that outlives the index, as request threads do
        ExecutorService searchThread = Executors.newSingleThreadExecutor();
        try
        {
            WeakReference<Object> graphRef = searchOnce(searchThread);
            memtableIndex = null;
            Awaitility.await("released graph is collected while its search thread lives")
                      .atMost(10, TimeUnit.SECONDS)
                      .until(() -> {
                          System.gc();
                          return graphRef.get() == null;
                      });
        }
        finally
        {
            searchThread.shutdownNow();
        }
    }

    private WeakReference<Object> searchOnce(ExecutorService searchThread) throws Exception
    {
        memtableIndex = new VectorMemtableIndex(indexContext, cfs.getCurrentMemtable(), indexContext.version());
        for (int pk = 0; pk < 200; pk++)
            addRow(pk, randomVectorSerialized());
        // a full-ring search goes to the graph, not brute force, so it takes the thread's searcher
        var fullRing = DataRange.allData(cfs.getPartitioner()).keyRange();
        searchThread.submit(() -> {
            var iterators = memtableIndex.orderBy(new QueryContext(), randomVectorOrderer(), null, fullRing, 10);
            try (var results = iterators.get(0))
            {
                assertTrue(results.hasNext());
            }
        }).get();
        return new WeakReference<>(memtableIndex.searchedGraph());
    }

    @Test
    public void indexIteratorTest()
    {
        // VSTODO
    }

    private Orderer randomVectorOrderer()
    {
        return new Orderer(indexContext, Operator.ANN, randomVectorSerialized(), ANNOptions.NONE);
    }

    private ByteBuffer randomVectorSerialized() {
        return randomVectorSerialized(dimensionCount);
    }

    private AbstractBounds<PartitionPosition> generateRandomBounds(List<DecoratedKey> keys)
    {
        PartitionPosition leftBound = getRandom().nextBoolean() ? partitioner.getMinimumToken().minKeyBound()
                                                                : keys.get(getRandom().nextIntBetween(0, keys.size() - 1)).getToken().minKeyBound();

        PartitionPosition rightBound = getRandom().nextBoolean() ? partitioner.getMinimumToken().minKeyBound()
                                                                 : keys.get(getRandom().nextIntBetween(0, keys.size() - 1)).getToken().maxKeyBound();

        AbstractBounds<PartitionPosition> keyRange;

        if (leftBound.isMinimum() && rightBound.isMinimum())
            keyRange = new Range<>(leftBound, rightBound);
        else
        {
            if (AbstractBounds.strictlyWrapsAround(leftBound, rightBound))
            {
                PartitionPosition temp = leftBound;
                leftBound = rightBound;
                rightBound = temp;
            }
            if (getRandom().nextBoolean())
                keyRange = new Bounds<>(leftBound, rightBound);
            else if (getRandom().nextBoolean())
                keyRange = new ExcludingBounds<>(leftBound, rightBound);
            else
                keyRange = new IncludingExcludingBounds<>(leftBound, rightBound);
        }
        return keyRange;
    }

    private void addRow(int pk, ByteBuffer value)
    {
        DecoratedKey key = makeKey(cfs.metadata(), pk);
        memtableIndex.index(key,
                            Clustering.EMPTY,
                            value,
                            cfs.getCurrentMemtable(),
                            new OpOrder().start());
        keyMap.put(key, pk);
    }

    private DecoratedKey makeKey(TableMetadata table, Integer partitionKey)
    {
        ByteBuffer key = table.partitionKeyType.fromString(partitionKey.toString());
        return table.partitioner.decorateKey(key);
    }
}
