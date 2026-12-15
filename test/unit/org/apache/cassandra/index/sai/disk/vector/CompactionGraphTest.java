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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.util.File;

import static org.junit.Assert.assertTrue;

public class CompactionGraphTest extends SAITester
{
    @Test
    public void testEmptyGraphRegistersNoGraphComponent() throws Exception
    {
        int dim = 16;
        Path tmpDir = Files.createTempDirectory("CompactionGraphTest");
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 16>)");
        IndexDescriptor indexDescriptor = IndexDescriptor.empty(new Descriptor(new File(tmpDir.toFile()), KEYSPACE, currentTable(), new SequenceBasedSSTableId(1)));
        var cfs = getCurrentColumnFamilyStore();
        var context = SAITester.createIndexContext("index", VectorType.getInstance(FloatType.instance, dim), cfs);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(context);

        var vts = VectorizationProvider.getInstance().getVectorTypeSupport();
        Random random = new Random(1);
        List<VectorFloat<?>> vectors = new ArrayList<>();
        for (int i = 0; i < 300; i++)
        {
            float[] v = new float[dim];
            for (int d = 0; d < dim; d++)
                v[d] = random.nextFloat();
            vectors.add(vts.createFloatVector(v));
        }
        var pq = ProductQuantization.compute(new ListRandomAccessVectorValues(vectors, dim), 4, 256, false);

        // a compaction whose vectors are all invalid adds none to its graph, so it writes no graph
        try (var graph = new CompactionGraph(components, pq, false, 100, true))
        {
            assertTrue(graph.isEmpty());
        }
        components.markComplete();
        for (var component : components.all())
            assertTrue("component " + component + " has no file", component.file().exists());
    }
}
