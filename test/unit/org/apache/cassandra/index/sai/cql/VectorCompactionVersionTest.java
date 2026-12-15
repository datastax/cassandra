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

import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;

import static org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph.MIN_PQ_ROWS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * A compaction writes the format of the sstable version it writes, not of the version the index was created at.
 */
public class VectorCompactionVersionTest extends VectorTester
{
    @Test
    public void testCompactionWritesTheFormatOfItsSSTableVersion()
    {
        Version original = SAIUtil.currentVersion();
        try
        {
            // the index is created at FA, which always fuses PQ codes into the graph
            SAIUtil.setCurrentVersion(Version.FA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 16>)");
            createVectorIndex("%s", "v", Map.of(), true);
            disableCompaction();
            for (int pk = 0; pk <= MIN_PQ_ROWS; pk++)
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(randomVector(16)));
            flush();

            // the selector moves to EC while the node runs, as a custom selector can; the index keeps its FA context, but
            // later sstables are written at EC, which cannot fuse codes, so the compaction must write PQ codes apart
            SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(Version.EC, Map.of()));
            for (int pk = MIN_PQ_ROWS + 1; pk <= MIN_PQ_ROWS + 100; pk++)
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(randomVector(16)));
            flush();
            compact();

            var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
            var indexes = sai.getIndexContext().getView().getIndexes();
            assertEquals(1, indexes.size());
            for (var segment : indexes.iterator().next().getSegments())
                assertNotNull("the compacted EC segment fused its PQ codes, as FA does",
                              ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph.getCompressedVectors());
        }
        finally
        {
            SAIUtil.setCurrentVersion(original);
        }
    }
}
