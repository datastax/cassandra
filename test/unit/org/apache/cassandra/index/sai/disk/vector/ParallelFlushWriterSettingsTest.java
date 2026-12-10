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

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A memtable's graph uses the flush settings and a graph built from sstables uses compaction's. At memtable flush, the
 * parallel graph writer's node-wide thread total is shared evenly by the flushes that can run at once, and its buffer
 * type comes from the flush setting when set, otherwise from compaction's.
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
            assertEquals(Math.max(1, FBUtilities.getAvailableProcessors() / 2 / concurrentFlushes), CassandraOnHeapGraph.parallelFlushWorkerThreads());
            assertFalse(CassandraOnHeapGraph.parallelFlushDirectBuffers());
        }
    }

    @Test
    public void testThreadTotalIsSharedByConcurrentFlushes()
    {
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 3 * concurrentFlushes))
        {
            assertEquals(3, CassandraOnHeapGraph.parallelFlushWorkerThreads());
        }
        try (WithProperties properties = new WithProperties().set(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 0))
        {
            assertEquals(1, CassandraOnHeapGraph.parallelFlushWorkerThreads());
        }
    }

    @Test
    public void testCompactionThreadsAreNotUsed()
    {
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .set(SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS, 3 * concurrentFlushes))
        {
            assertEquals(Math.max(1, FBUtilities.getAvailableProcessors() / 2 / concurrentFlushes), CassandraOnHeapGraph.parallelFlushWorkerThreads());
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
