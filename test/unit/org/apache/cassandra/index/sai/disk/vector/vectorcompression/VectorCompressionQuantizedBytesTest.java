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

import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.disk.vector.VectorSourceModel;

import static org.apache.cassandra.index.sai.disk.vector.VectorCompression.CompressionType.PRODUCT_QUANTIZATION;

public class VectorCompressionQuantizedBytesTest extends AbstractVectorCompressionTest
{
    @Test
    public void testQuantizedBytesSetsThePqCodeSize() throws IOException
    {
        // OTHER would use 192 bytes for 768 dimensions; quantized_bytes overrides it
        testOne(CassandraOnHeapGraph.MIN_PQ_ROWS, VectorSourceModel.OTHER, 768, ", 'quantized_bytes': '96'",
                new VectorCompression(PRODUCT_QUANTIZATION, 768 * Float.BYTES, 96));
    }
}
