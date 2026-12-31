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

package org.apache.cassandra.test.microbench.index.sai;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.utils.CloseableIterator;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Queries of a memtable vector index, called directly. Run it with {@code -prof gc} to see the allocation per query:
 * {@code ant microbench -Dbenchmark.name=MemtableVectorQueryBench "-Djmh.args=-prof gc"}
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = "-Xmx4g")
@Threads(1)
@State(Scope.Benchmark)
public class MemtableVectorQueryBench extends SAITester
{
    private static final int LIMIT = 10;

    @Param({ "1536" })
    public int dimension;

    @Param({ "1000", "10000" })
    public int rows;

    /** The value of {@code cassandra.sai.vector.memtable_index.vector_type}. */
    @Param({ "fp32_copy", "aint8_rerank_fp32" })
    public String vectorType;

    /** Whether an AINT8 index stays below its training threshold, so it scores with the full-precision vectors. */
    @Param({ "true", "false" })
    public boolean cold;

    @Param({ "trie" })
    public String memtable;

    private ColumnFamilyStore cfs;
    private VectorMemtableIndex index;
    private List<PrimaryKey> keys;
    private Orderer[] orderers;
    private int next;

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.setString(vectorType);
        if (cold)
            CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_TRAINING_VECTORS.setInt(2 * rows);

        CQLTester.setUpClass();
        CQLTester.prepareServer();
        beforeTest();
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val vector<float, " + dimension + ">) WITH memtable = '" + memtable + '\'');
        String name = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'cosine'}");
        disableCompaction();
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (pk, val) VALUES (?, ?)", i, randomVectorBoxed(dimension));

        cfs = getCurrentColumnFamilyStore();
        IndexContext context = getIndexContext(name);
        index = (VectorMemtableIndex) context.initializeMemtableIndex(cfs.getCurrentMemtable());
        if (index.getRowCount() != rows)
            throw new IllegalStateException("The memtable index has " + index.getRowCount() + " rows, not " + rows);

        keys = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++)
            keys.add(context.keyFactory().create(cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(i)), Clustering.EMPTY));
        keys.sort(PrimaryKey::compareTo);

        orderers = new Orderer[64];
        for (int i = 0; i < orderers.length; i++)
            orderers[i] = new Orderer(context, Operator.ANN, randomVectorSerialized(dimension), ANNOptions.NONE);
    }

    @TearDown(Level.Trial)
    public void teardown() throws Throwable
    {
        CommitLog.instance.shutdownBlocking();
        CQLTester.cleanup();
    }

    /** A hybrid query where every row matches the other predicates, answered by scoring each of them. */
    @Benchmark
    public void hybridBruteForce(Blackhole bh)
    {
        VectorMemtableIndex.GLOBAL_BRUTE_FORCE_ROWS = Integer.MAX_VALUE;
        // brute force is used when all the candidates are asked for
        hybrid(rows, bh);
    }

    /** The same query, answered by a graph search that accepts only the matching rows. */
    @Benchmark
    public void hybridGraph(Blackhole bh)
    {
        VectorMemtableIndex.GLOBAL_BRUTE_FORCE_ROWS = 0;
        hybrid(LIMIT, bh);
    }

    private void hybrid(int limit, Blackhole bh)
    {
        try (CloseableIterator<PrimaryKeyWithSortKey> results = index.orderResultsBy(new QueryContext(), keys, nextOrderer(), limit))
        {
            consume(results, bh);
        }
    }

    /** A query that only has the ANN ordering. */
    @Benchmark
    public void ann(Blackhole bh)
    {
        for (CloseableIterator<PrimaryKeyWithSortKey> results : index.orderBy(new QueryContext(),
                                                                               nextOrderer(),
                                                                               null,
                                                                               DataRange.allData(cfs.getPartitioner()).keyRange(),
                                                                               LIMIT))
        {
            try (results)
            {
                consume(results, bh);
            }
        }
    }

    private Orderer nextOrderer()
    {
        return orderers[next++ % orderers.length];
    }

    private static void consume(CloseableIterator<PrimaryKeyWithSortKey> results, Blackhole bh)
    {
        for (int i = 0; i < LIMIT && results.hasNext(); i++)
            bh.consume(results.next());
    }
}
