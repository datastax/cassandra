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

package org.apache.cassandra.index.sai.disk.vector.vectorcompression;

import java.io.IOException;

import org.junit.Test;

import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.disk.vector.VectorSourceModel;

import static org.apache.cassandra.index.sai.disk.vector.VectorCompression.CompressionType.PRODUCT_QUANTIZATION;
import static org.junit.Assert.assertEquals;

public class VectorCompressionQuantizedBytesTest extends AbstractVectorCompressionTest
{
    @Test
    public void testQuantizedBytesSetsThePqCodeSize() throws IOException
    {
        // OTHER would use 192 bytes for 768 dimensions; quantized_bytes overrides it
        testOne(CassandraOnHeapGraph.MIN_PQ_ROWS, VectorSourceModel.OTHER, 768, ", 'quantized_bytes': '96'",
                new VectorCompression(PRODUCT_QUANTIZATION, 768 * Float.BYTES, 96));
    }

    @Test
    public void testQuantizedBytesWithSourceModel() throws IOException
    {
        // ADA002 would use 8 bytes for 16 dimensions, and OTHER's overquery applies to other sizes
        VectorCompression compression = new VectorCompression(PRODUCT_QUANTIZATION, 16 * Float.BYTES, 2);
        testOne(CassandraOnHeapGraph.MIN_PQ_ROWS, VectorSourceModel.ADA002, 16, ", 'quantized_bytes': '2'", compression);
        assertEquals(299, VectorSourceModel.ADA002.rerankKFor(100, compression));
    }

    @Test
    public void testCompactionWritesQuantizedBytes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 16>) " +
                    "WITH compaction = {'class': 'UnifiedCompactionStrategy', 'num_shards': 1, 'enabled': false}");
        String name = createSAIIndex("v", "{'quantized_bytes': '8'}");
        for (int i = 0; i < CassandraOnHeapGraph.MIN_PQ_ROWS; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, randomVectorBoxed(16));
        flush();
        assertEquals(8, codeBytes(name));

        // the same index with another quantized_bytes loads the sstables with their 8-byte segments
        snapshot("pq8");
        truncate(false);
        dropIndex("DROP INDEX %s." + name);
        assertEquals(name, createSAIIndex("v", "{'quantized_bytes': '5'}"));
        restoreSnapshot("pq8");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", CassandraOnHeapGraph.MIN_PQ_ROWS, randomVectorBoxed(16));
        flush();

        compact();
        waitForCompactionsFinished();
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
        assertEquals(5, codeBytes(name));
    }

    private int codeBytes(String name)
    {
        var index = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        var segment = index.getIndexContext().getView().iterator().next().getSegments().get(0);
        return ((V2VectorIndexSearcher) segment.getIndexSearcher()).getCompression().getCompressedSize();
    }
}
