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

package org.apache.cassandra.index.sai.cql;

import java.lang.reflect.Field;

import org.junit.BeforeClass;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.io.compress.BufferType;

import static org.junit.Assert.assertEquals;

/**
 * {@link VectorStreamingIndexTest} on memtables that store their cells off-heap, as the default memtable allocation
 * type does, so memtable indexes read stored vectors in native memory.
 */
public class VectorStreamingIndexOffHeapTest extends VectorStreamingIndexTest
{
    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.daemonInitialization();
        try
        {
            Field confField = DatabaseDescriptor.class.getDeclaredField("conf");
            confField.setAccessible(true);
            ((Config) confField.get(null)).memtable_allocation_type = Config.MemtableAllocationType.offheap_objects;
        }
        catch (NoSuchFieldException | IllegalAccessException e)
        {
            throw new RuntimeException(e);
        }
        CQLTester.setUpClass();
        assertEquals(BufferType.OFF_HEAP, TrieMemtable.BUFFER_TYPE);
    }
}
