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

package org.apache.cassandra.db.tries;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;

import org.junit.Test;

import org.agrona.concurrent.UnsafeBuffer;
import org.apache.cassandra.io.compress.BufferType;

import static org.apache.cassandra.db.tries.BufferManagerMultibuf.BUF_START_SIZE;
import static org.apache.cassandra.db.tries.BufferManagerMultibuf.OFF_HEAP_ALIGNMENT;
import static org.apache.cassandra.db.tries.InMemoryReadTrie.CELL_SIZE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class BufferManagerMultibufTest
{
    /// Off-heap buffers up to 4 MiB start on a cache line and have their nominal size, which is all that the used
    /// size counts.
    @Test
    public void testOffHeapBuffersAligned() throws TrieSpaceExhaustedException
    {
        BufferManagerMultibuf manager = new BufferManagerMultibuf(BufferType.OFF_HEAP, InMemoryBaseTrie.ExpectedLifetime.SHORT, null);
        int cells = (BUF_START_SIZE << 15) / CELL_SIZE - BUF_START_SIZE / CELL_SIZE;
        for (int i = 0; i < cells; ++i)
            manager.allocateCell();

        for (int i = 0; i < 15; ++i)
        {
            UnsafeBuffer buffer = manager.buffers[i];
            assertEquals("buffer " + i, 0, buffer.addressOffset() % OFF_HEAP_ALIGNMENT);
            assertEquals("buffer " + i, BUF_START_SIZE << i, buffer.capacity());
        }
        assertEquals((long) cells * CELL_SIZE, manager.usedSizeOffHeap());
        manager.discardBuffers();
    }

    /// Discarding the buffers releases the memory allocated for them, not only the aligned parts.
    @Test
    public void testDiscardReleasesOffHeapBuffers() throws TrieSpaceExhaustedException
    {
        BufferPoolMXBean direct = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)
                                                   .stream()
                                                   .filter(b -> b.getName().equals("direct"))
                                                   .findFirst()
                                                   .get();
        BufferManagerMultibuf manager = new BufferManagerMultibuf(BufferType.OFF_HEAP, InMemoryBaseTrie.ExpectedLifetime.SHORT, null);
        for (int i = 0; i < BUF_START_SIZE * 3 / CELL_SIZE; ++i)
            manager.allocateCell();
        long used = direct.getMemoryUsed();
        manager.discardBuffers();
        assertEquals(BUF_START_SIZE * 3 + 2 * OFF_HEAP_ALIGNMENT, used - direct.getMemoryUsed());
    }

    @Test
    public void testOnHeapBuffersUnchanged() throws TrieSpaceExhaustedException
    {
        BufferManagerMultibuf manager = new BufferManagerMultibuf(BufferType.ON_HEAP, InMemoryBaseTrie.ExpectedLifetime.SHORT, null);
        for (int i = 0; i < BUF_START_SIZE * 3 / CELL_SIZE; ++i)
            manager.allocateCell();
        for (int i = 0; i < 2; ++i)
        {
            assertFalse(manager.buffers[i].byteBuffer().isDirect());
            assertEquals(BUF_START_SIZE << i, manager.buffers[i].byteBuffer().array().length);
        }
    }
}
