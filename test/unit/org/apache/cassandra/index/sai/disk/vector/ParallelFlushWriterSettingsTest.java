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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * At memtable flush, the parallel graph writer runs on one pool shared by all flushes, sized by the flush thread setting,
 * and its buffer type comes from the flush setting when set, otherwise from compaction's. Compaction's settings come
 * from the cassandra.sai.vector.compaction.* properties when set, otherwise from the deprecated names. Which writer a flush,
 * an index build or a compaction uses is checked by VectorParallelFlushTest.
 */
public class ParallelFlushWriterSettingsTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testDefaults()
    {
        int defaultThreads;
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_ENABLED)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_ENABLED)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS))
        {
            defaultThreads = CassandraOnHeapGraph.parallelFlushThreads();
            assertFalse(CassandraOnHeapGraph.parallelFlushDirectBuffers());
            assertFalse(CompactionGraph.parallelEncodingWritingEnabled());
            assertEquals(0, CompactionGraph.parallelEncodingWritingNumThreads());
            assertFalse(CompactionGraph.parallelEncodingWritingDirectBuffers());
        }
        // the flush thread total defaults to half the available processors
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, FBUtilities.getAvailableProcessors() / 2))
        {
            assertEquals(defaultThreads, CassandraOnHeapGraph.parallelFlushThreads());
        }
    }

    @Test
    public void testFlushThreads()
    {
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 3))
        {
            assertEquals(3, CassandraOnHeapGraph.parallelFlushThreads());
        }
        // 0 means all the available processors, as for compaction
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 0))
        {
            assertEquals(FBUtilities.getAvailableProcessors(), CassandraOnHeapGraph.parallelFlushThreads());
        }
    }

    /**
     * Every flush gets the same pool. Its size is the flush thread setting read when the pool is first used, which may be
     * before this test runs, so the size is covered by testFlushThreads rather than here.
     */
    @Test
    public void testFlushPoolIsShared()
    {
        ExecutorPlus pool = CassandraOnHeapGraph.parallelFlushWriterPool();
        assertSame(pool, CassandraOnHeapGraph.parallelFlushWriterPool());
    }

    @Test
    public void testCompactionThreadsAreNotUsed()
    {
        int threads;
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS))
        {
            threads = CassandraOnHeapGraph.parallelFlushThreads();
        }
        // a compaction thread count that would change the flush thread count if the flush setting used it
        int compactionThreads = threads + 1;
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, compactionThreads)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS, compactionThreads))
        {
            assertEquals(threads, CassandraOnHeapGraph.parallelFlushThreads());
        }
    }

    @Test
    public void testDirectBuffersFallBackToCompactionSetting()
    {
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS)
                                                             .set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, true))
        {
            assertTrue(CassandraOnHeapGraph.parallelFlushDirectBuffers());
        }
    }

    @Test
    public void testDirectBuffersFallBackToDeprecatedCompactionName()
    {
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, true))
        {
            assertTrue(CassandraOnHeapGraph.parallelFlushDirectBuffers());
        }
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS)
                                                             .set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, false)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, true))
        {
            assertFalse(CassandraOnHeapGraph.parallelFlushDirectBuffers());
        }
    }

    @Test
    public void testDirectBuffersFlushSettingOverridesCompaction()
    {
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, true)
                                                             .set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, false))
        {
            assertFalse(CassandraOnHeapGraph.parallelFlushDirectBuffers());
        }
    }

    @Test
    public void testCompactionSettingsFallBackToDeprecatedNames()
    {
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_ENABLED)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_ENABLED, true)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS, 5)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, true))
        {
            assertTrue(CompactionGraph.parallelEncodingWritingEnabled());
            assertEquals(5, CompactionGraph.parallelEncodingWritingNumThreads());
            assertTrue(CompactionGraph.parallelEncodingWritingDirectBuffers());
        }
    }

    @Test
    public void testCompactionSettingsOverrideDeprecatedNames()
    {
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_ENABLED, false)
                                                             .set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 3)
                                                             .set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, false)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_ENABLED, true)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS, 5)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, true))
        {
            assertFalse(CompactionGraph.parallelEncodingWritingEnabled());
            assertEquals(3, CompactionGraph.parallelEncodingWritingNumThreads());
            assertFalse(CompactionGraph.parallelEncodingWritingDirectBuffers());
        }
    }
}
