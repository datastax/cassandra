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

import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.cql.VectorTester;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.utils.RowIdWithScore;
import org.apache.cassandra.utils.CloseableIterator;

import static org.junit.Assert.assertTrue;

public class CassandraDiskAnnTest extends VectorTester
{
    @Test
    public void testSecondCloseDoesNotEndNextSearch()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 16>)");
        String name = createSAIIndex("v", null);
        for (int i = 0; i < 1100; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, randomVectorBoxed(16));
        flush();

        var index = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
        var segment = index.getIndexContext().getView().iterator().next().getSegments().get(0);
        var graph = ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph;

        var first = search(graph);
        first.close();
        try (var next = search(graph))
        {
            first.close();
            next.next();
            // the next result needs a resume of the search
            assertTrue(next.hasNext());
        }
    }

    private CloseableIterator<RowIdWithScore> search(CassandraDiskAnn graph)
    {
        var query = VectorizationProvider.getInstance().getVectorTypeSupport().createFloatVector(randomVector(16));
        return graph.search(query, 1, 10, Float.NEGATIVE_INFINITY, false, Bits.ALL, new QueryContext(), visited -> {});
    }
}
