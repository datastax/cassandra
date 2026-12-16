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
import static org.junit.Assert.assertTrue;

/**
 * At memtable flush, the parallel graph writer's node-wide thread total is shared evenly by the flushes that can run at
 * once, and its buffer type comes from the flush setting when set, otherwise from compaction's. Compaction's settings come
 * from the cassandra.sai.vector.compaction.* properties when set, otherwise from the deprecated names. Which writer a flush,
 * an index build or a compaction uses is checked by VectorParallelFlushTest.
 */
public class ParallelFlushWriterSettingsTest
{
    private static int concurrentFlushes;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
        concurrentFlushes = DatabaseDescriptor.getFlushWriters() * DatabaseDescriptor.getNonLocalSystemKeyspacesDataFileLocations().length;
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
            defaultThreads = CassandraOnHeapGraph.parallelFlushWorkerThreads();
            assertFalse(CassandraOnHeapGraph.parallelFlushDirectBuffers());
            assertFalse(CompactionGraph.parallelEncodingWritingEnabled());
            assertEquals(0, CompactionGraph.parallelEncodingWritingNumThreads());
            assertFalse(CompactionGraph.parallelEncodingWritingDirectBuffers());
        }
        // the flush thread total defaults to half the available processors
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, FBUtilities.getAvailableProcessors() / 2))
        {
            assertEquals(defaultThreads, CassandraOnHeapGraph.parallelFlushWorkerThreads());
        }
    }

    @Test
    public void testThreadTotalIsSharedByConcurrentFlushes()
    {
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 3 * concurrentFlushes))
        {
            assertEquals(3, CassandraOnHeapGraph.parallelFlushWorkerThreads());
        }
        // 0 means all the available processors, as for compaction
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 0))
        {
            assertEquals(Math.max(1, FBUtilities.getAvailableProcessors() / concurrentFlushes), CassandraOnHeapGraph.parallelFlushWorkerThreads());
        }
    }

    @Test
    public void testCompactionThreadsAreNotUsed()
    {
        int threads;
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS))
        {
            threads = CassandraOnHeapGraph.parallelFlushWorkerThreads();
        }
        // a compaction thread count that would give each flush one more thread if the flush setting used it
        int compactionThreads = (threads + 1) * concurrentFlushes;
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, compactionThreads)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS, compactionThreads))
        {
            assertEquals(threads, CassandraOnHeapGraph.parallelFlushWorkerThreads());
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
