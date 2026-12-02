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

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * A memtable's graph uses the flush settings and a graph built from sstables uses compaction's. At memtable flush, the
 * parallel graph writer runs on one pool shared by all flushes, sized by the flush thread setting, and its buffer type
 * comes from the flush setting when set, otherwise from compaction's.
 */
public class ParallelFlushWriterSettingsTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testWriterFollowsGraphSource()
    {
        boolean flush = CassandraOnHeapGraph.PARALLEL_FLUSH_WRITING;
        boolean compaction = CompactionGraph.PARALLEL_ENCODING_WRITING;
        try
        {
            for (boolean enabled : new boolean[]{ false, true })
            {
                CassandraOnHeapGraph.PARALLEL_FLUSH_WRITING = enabled;
                CompactionGraph.PARALLEL_ENCODING_WRITING = !enabled;
                assertEquals(enabled, CassandraOnHeapGraph.useParallelWriter(true));
                assertEquals(!enabled, CassandraOnHeapGraph.useParallelWriter(false));
            }
        }
        finally
        {
            CassandraOnHeapGraph.PARALLEL_FLUSH_WRITING = flush;
            CompactionGraph.PARALLEL_ENCODING_WRITING = compaction;
        }
    }

    @Test
    public void testDefaults()
    {
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS))
        {
            assertEquals(Math.max(1, FBUtilities.getAvailableProcessors() / 2), CassandraOnHeapGraph.parallelFlushThreads());
            assertFalse(CassandraOnHeapGraph.parallelFlushDirectBuffers());
        }
    }

    @Test
    public void testFlushThreads()
    {
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 3))
        {
            assertEquals(3, CassandraOnHeapGraph.parallelFlushThreads());
        }
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 0))
        {
            assertEquals(1, CassandraOnHeapGraph.parallelFlushThreads());
        }
    }

    @Test
    public void testFlushPoolIsSharedAndSized()
    {
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 3))
        {
            ExecutorPlus pool = CassandraOnHeapGraph.parallelFlushWriterPool();
            assertSame(pool, CassandraOnHeapGraph.parallelFlushWriterPool());
            assertEquals(3, pool.getMaximumPoolSize());
        }
    }

    @Test
    public void testCompactionThreadsAreNotUsed()
    {
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 3))
        {
            assertEquals(Math.max(1, FBUtilities.getAvailableProcessors() / 2), CassandraOnHeapGraph.parallelFlushThreads());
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
}
