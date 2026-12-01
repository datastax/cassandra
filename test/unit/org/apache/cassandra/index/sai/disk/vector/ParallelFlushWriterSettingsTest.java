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

import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_FLUSH_NUM_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_FLUSH_USE_DIRECT_BUFFERS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The parallel graph writer's thread count and buffer type at flush and index build come from the flush settings when
 * they are set, and otherwise from the settings compaction uses.
 */
public class ParallelFlushWriterSettingsTest
{
    @Test
    public void testDefaults()
    {
        try (WithProperties properties = new WithProperties().clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_FLUSH_NUM_THREADS)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_FLUSH_USE_DIRECT_BUFFERS)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS))
        {
            assertEquals(0, CassandraOnHeapGraph.parallelFlushWorkerThreads());
            assertFalse(CassandraOnHeapGraph.parallelFlushDirectBuffers());
        }
    }

    @Test
    public void testFallsBackToCompactionSettings()
    {
        try (WithProperties properties = new WithProperties().clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_FLUSH_NUM_THREADS)
                                                             .clear(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_FLUSH_USE_DIRECT_BUFFERS)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS, 3)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, true))
        {
            assertEquals(3, CassandraOnHeapGraph.parallelFlushWorkerThreads());
            assertTrue(CassandraOnHeapGraph.parallelFlushDirectBuffers());
        }
    }

    @Test
    public void testFlushSettingsOverrideCompactionSettings()
    {
        try (WithProperties properties = new WithProperties().set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS, 3)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS, true)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_FLUSH_NUM_THREADS, 5)
                                                             .set(SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_FLUSH_USE_DIRECT_BUFFERS, false))
        {
            assertEquals(5, CassandraOnHeapGraph.parallelFlushWorkerThreads());
            assertFalse(CassandraOnHeapGraph.parallelFlushDirectBuffers());
        }
    }
}
