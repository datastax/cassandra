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
package org.apache.cassandra.index.sai.disk.v1.bitpack;


import java.util.function.LongFunction;

import org.junit.Test;

import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.v1.LongArray;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.MetadataWriter;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;
import org.apache.cassandra.io.util.FileHandle;

public class NumericValuesTest extends SaiRandomizedTest
{
    @Test
    public void testMonotonic() throws Exception
    {
        doTest(true);
    }

    @Test
    public void testRegular() throws Exception
    {
        doTest(false);
    }

    @Test
    public void testRepeatsMonotonicValues() throws Exception
    {
        testRepeatedNumericValues(true);
    }

    @Test
    public void testRepeatsRegularValues() throws Exception
    {
        testRepeatedNumericValues(false);
    }

    private void testRepeatedNumericValues(boolean monotonic) throws Exception
    {
        int length = 64_000;
        final IndexDescriptor indexDescriptor = newIndexDescriptor();
        writeTokens(monotonic, indexDescriptor, new long[length], prev -> 1000L);

        IndexComponents.ForRead components = indexDescriptor.perSSTableComponents();
        final MetadataSource source = MetadataSource.loadMetadata(components);

        IndexComponent.ForRead tokens = components.get(IndexComponentType.TOKEN_VALUES);

        NumericValuesMeta tokensMeta = new NumericValuesMeta(source.get(tokens));

        try (FileHandle fileHandle = tokens.createFileHandle();
             LongArray reader = monotonic ? new MonotonicBlockPackedReader(fileHandle, tokensMeta).open()
                                          : new BlockPackedReader(fileHandle, tokensMeta).open())
        {
            for (int x = 0; x < length; x++)
            {
                assertEquals(reader.get(x), 1000);
            }
        }
    }

    @Test
    public void testRepeatsRegularValuesFindTokenRowID() throws Exception
    {
        testRepeatedNumericValuesFindTokenRowID();
    }

    @Test
    public void testTokenFind() throws Exception
    {
        final long[] array = new long[64_000];
        final IndexDescriptor indexDescriptor = newIndexDescriptor();
        writeTokens(false, indexDescriptor, array, prev -> prev + nextInt(2, 100));

        IndexComponents.ForRead components = indexDescriptor.perSSTableComponents();
        final MetadataSource source = MetadataSource.loadMetadata(components);
        IndexComponent.ForRead tokens = components.get(IndexComponentType.TOKEN_VALUES);
        NumericValuesMeta tokensMeta = new NumericValuesMeta(source.get(tokens));

        try (FileHandle fileHandle = tokens.createFileHandle();
             LongArray reader = new BlockPackedReader(fileHandle, tokensMeta).open())
        {
            assertEquals(array.length, reader.length());

            for (int x = 0; x < array.length; x++)
            {
                long rowId = reader.ceilingIndex(array[x]);
                assertEquals("rowID=" + x + " token=" + array[x], x, rowId);
                assertEquals(rowId, reader.ceilingIndex(array[x]));
            }
        }

        // non-exact match
        try (FileHandle fileHandle = tokens.createFileHandle();
             LongArray reader = new BlockPackedReader(fileHandle, tokensMeta).open())
        {
            assertEquals(array.length, reader.length());

            for (int x = 0; x < array.length; x++)
            {
                long rowId = reader.ceilingIndex(array[x] - 1);
                assertEquals("rowID=" + x + " matched token=" + array[x] + " target token="+(array[x] - 1), x, rowId);
                assertEquals(rowId, reader.ceilingIndex(array[x] - 1));
            }
        }
    }

    @Test
    public void testFloorInEarlierBlockThanLastCeiling() throws Exception
    {
        final long[] array = new long[64_000];
        final IndexDescriptor indexDescriptor = newIndexDescriptor();
        writeTokens(false, indexDescriptor, array, prev -> prev + nextInt(2, 100));

        IndexComponents.ForRead components = indexDescriptor.perSSTableComponents();
        final MetadataSource source = MetadataSource.loadMetadata(components);
        IndexComponent.ForRead tokens = components.get(IndexComponentType.TOKEN_VALUES);
        NumericValuesMeta tokensMeta = new NumericValuesMeta(source.get(tokens));

        // the floor of a value just before a ceiling is the row before the ceiling, also in an earlier block
        try (FileHandle fileHandle = tokens.createFileHandle();
             LongArray reader = new BlockPackedReader(fileHandle, tokensMeta).open())
        {
            for (int x = 1; x < array.length; x++)
            {
                assertEquals(x, reader.ceilingIndex(array[x]));
                assertEquals("rowID=" + x + " target token=" + (array[x] - 1), x - 1, reader.floorIndex(array[x] - 1));
            }
            assertEquals(0, reader.floorIndex(array[0]));
            assertEquals(-1, reader.floorIndex(array[0] - 1));
        }
    }

    @Test
    public void testFloorOfNoValues() throws Exception
    {
        final IndexDescriptor indexDescriptor = newIndexDescriptor();
        writeTokens(false, indexDescriptor, new long[0], prev -> prev + 1);

        IndexComponents.ForRead components = indexDescriptor.perSSTableComponents();
        final MetadataSource source = MetadataSource.loadMetadata(components);
        IndexComponent.ForRead tokens = components.get(IndexComponentType.TOKEN_VALUES);
        NumericValuesMeta tokensMeta = new NumericValuesMeta(source.get(tokens));

        try (FileHandle fileHandle = tokens.createFileHandle();
             LongArray reader = new BlockPackedReader(fileHandle, tokensMeta).open())
        {
            assertEquals(-1, reader.floorIndex(0));
        }
    }

    private void testRepeatedNumericValuesFindTokenRowID() throws Exception
    {
        int length = 64_000;
        final IndexDescriptor indexDescriptor = newIndexDescriptor();
        writeTokens(false, indexDescriptor, new long[length], prev -> 1000L);
        IndexComponents.ForRead components = indexDescriptor.perSSTableComponents();
        final MetadataSource source = MetadataSource.loadMetadata(components);
        IndexComponent.ForRead tokens = components.get(IndexComponentType.TOKEN_VALUES);
        NumericValuesMeta tokensMeta = new NumericValuesMeta(source.get(tokens));

        try (FileHandle fileHandle = tokens.createFileHandle();
             LongArray reader = new BlockPackedReader(fileHandle, tokensMeta).open())
        {
            for (int x = 0; x < length; x++)
            {
                long rowID = reader.ceilingIndex(1000L);

                assertEquals(0, rowID);
            }
        }
    }

    private void doTest(boolean monotonic) throws Exception
    {
        final long[] array = new long[64_000];
        final IndexDescriptor indexDescriptor = newIndexDescriptor();
        writeTokens(monotonic, indexDescriptor, array, prev -> monotonic ? prev + nextInt(100) : nextLong(0, Long.MAX_VALUE));

        IndexComponents.ForRead components = indexDescriptor.perSSTableComponents();
        final MetadataSource source = MetadataSource.loadMetadata(components);
        IndexComponent.ForRead tokens = components.get(IndexComponentType.TOKEN_VALUES);
        NumericValuesMeta tokensMeta = new NumericValuesMeta(source.get(tokens));

        try (FileHandle fileHandle = tokens.createFileHandle();
             LongArray reader = (monotonic ? new MonotonicBlockPackedReader(fileHandle, tokensMeta)
                                           : new BlockPackedReader(fileHandle, tokensMeta)).open())
        {
            assertEquals(array.length, reader.length());

            for (int x = 0; x < array.length; x++)
            {
                assertEquals(array[x], reader.get(x));
            }
        }
    }

    private void writeTokens(boolean monotonic, IndexDescriptor indexDescriptor, long[] array, LongFunction<Long> generator) throws Exception
    {
        final int blockSize = 1 << nextInt(8, 15);

        long current = 0;
        IndexComponents.ForWrite components = indexDescriptor.newPerSSTableComponentsForWrite();
        try (MetadataWriter metadataWriter = new MetadataWriter(components);
             final NumericValuesWriter numericWriter = new NumericValuesWriter(components.addOrGet(IndexComponentType.TOKEN_VALUES),
                                                                               metadataWriter,
                                                                               monotonic,
                                                                               blockSize))
        {
            for (int x = 0; x < array.length; x++)
            {
                current = generator.apply(current);

                numericWriter.add(current);

                array[x] = current;
            }
        }
        components.markComplete();
    }
}
