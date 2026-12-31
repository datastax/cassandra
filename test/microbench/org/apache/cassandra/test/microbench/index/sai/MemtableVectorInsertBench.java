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

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.index.sai.SAITester;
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

/**
 * CQL inserts into a table with a vector index, whose memtable each iteration starts empty. Run it with
 * {@code -prof gc} to see the allocation per insert:
 * {@code ant microbench -Dbenchmark.name=MemtableVectorInsertBench "-Djmh.args=-prof gc"}
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 4, time = 2)
@Measurement(iterations = 6, time = 2)
@Fork(value = 1, jvmArgsAppend = "-Xmx4g")
@Threads(1)
@State(Scope.Benchmark)
public class MemtableVectorInsertBench extends SAITester
{
    @Param({ "1536" })
    public int dimension;

    /** The value of {@code cassandra.sai.vector.memtable_index.vector_type}. */
    @Param({ "fp32_copy", "aint8_rerank_fp32" })
    public String vectorType;

    /** Whether an AINT8 index stays below its training threshold, so it scores with the full-precision vectors. */
    @Param({ "true", "false" })
    public boolean cold;

    @Param({ "trie" })
    public String memtable;

    private ByteBuffer[] vectors;
    private int next;

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.setString(vectorType);
        if (cold)
            CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_TRAINING_VECTORS.setInt(20_000);

        CQLTester.setUpClass();
        CQLTester.prepareServer();
        beforeTest();
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val vector<float, " + dimension + ">) WITH memtable = '" + memtable + '\'');
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'cosine'}");
        disableCompaction();

        vectors = new ByteBuffer[8192];
        for (int i = 0; i < vectors.length; i++)
            vectors[i] = randomVectorSerialized(dimension);
    }

    @Setup(Level.Iteration)
    public void truncate()
    {
        getCurrentColumnFamilyStore().truncateBlockingWithoutSnapshot();
        next = 0;
    }

    @TearDown(Level.Trial)
    public void teardown() throws Throwable
    {
        CommitLog.instance.shutdownBlocking();
        CQLTester.cleanup();
    }

    @Benchmark
    public void insert() throws Throwable
    {
        int i = next++;
        execute("INSERT INTO %s (pk, val) VALUES (?, ?)", i, vectors[i % vectors.length]);
    }
}
