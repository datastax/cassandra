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

import org.junit.Test;

import static org.junit.Assert.assertEquals;

/**
 * Points inserted in order around a ring leave part of a memtable's graph unreachable from its entry node. JVector's
 * orphan repair at flush reconnects them, so a radius search over the flushed index returns every row.
 */
public class VectorRingRadiusTest extends VectorTester
{
    private static final int ROWS = 2502;

    @Test
    public void testFlushedRadiusSearchReturnsEveryRow()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        disableCompaction();
        float lat = 40, lon = -100, radiusDegrees = 0.5f;
        for (int pk = 0; pk < ROWS; pk++)
        {
            double angle = 2 * Math.PI * pk / ROWS;
            execute("INSERT INTO %s (pk, val) VALUES (?, ?)", pk,
                    vector((float) (lat + radiusDegrees * Math.sin(angle)), (float) (lon + radiusDegrees * Math.cos(angle))));
        }
        // every point is ~56 km from the center; 200 km covers them all
        String query = "SELECT pk FROM %s WHERE GEO_DISTANCE(val, ?) < 200000";
        flush();
        assertEquals(ROWS, execute(query, vector(lat, lon)).size());
    }
}
