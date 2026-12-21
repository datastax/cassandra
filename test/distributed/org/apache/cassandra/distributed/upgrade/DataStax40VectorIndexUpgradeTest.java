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

package org.apache.cassandra.distributed.upgrade;

import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

/**
 * Vector indexes built on SSTables with SAI components of an older version than the index, along the rollback path
 * from DataStax 4.0: 4.0 in NONE, 5.0 in HCD_1, then 4.0 in NONE again.
 */
public class DataStax40VectorIndexUpgradeTest extends DataStax40UpgradeTestBase
{
    // Enough rows for the first SSTable's graph to train a PQ that the second SSTable's graph is built with. The node
    // has one data directory, so each flush writes one SSTable, and one compactor, so the build indexes them in turn.
    private static final int ROWS_PER_SSTABLE = CassandraOnHeapGraph.MIN_PQ_ROWS;

    private final float[][] vectors = randomVectors(2 * ROWS_PER_SSTABLE);

    @Test
    public void testRollbackAfterBuildOn50() throws Throwable
    {
        Version v40 = dataStax40Version();
        try (UpgradeableCluster cluster = clusterBuilder(1, v40).withDataDirCount(1)
                                                                .appendConfig(config -> config.set("concurrent_compactors", 1))
                                                                .createWithoutStarting())
        {
            writeSSTablesWithOlderComponents(cluster);

            restart(cluster, 1, CURRENT_VERSION, "HCD_1");
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX vec_idx ON %s.t(vec) USING 'StorageAttachedIndex'"));
            awaitIndexQueryable(cluster, "vec_idx");
            assertNearestRows(cluster);

            restart(cluster, 1, v40, null);
            awaitIndexQueryable(cluster, "vec_idx");
            assertNearestRows(cluster);
        }
    }

    /**
     * Starts the 4.0 node with SAI version {@code db} and writes two SSTables with a numeric SAI index and unindexed
     * vectors.
     */
    private void writeSSTablesWithOlderComponents(UpgradeableCluster cluster)
    {
        try (WithProperties properties = new WithProperties().set(SAI_CURRENT_VERSION, "db"))
        {
            cluster.startup();
            init(cluster);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int PRIMARY KEY, v int, vec vector<float, 8>) " +
                                              "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX v_idx ON %s.t(v) USING 'StorageAttachedIndex'"));
            awaitIndexQueryable(cluster, "v_idx");
            for (int pk = 0; pk < vectors.length; pk++)
            {
                String insert = "INSERT INTO %s.t (pk, v, vec) VALUES (?, ?, " + Arrays.toString(vectors[pk]) + ')';
                cluster.coordinator(1).execute(withKeyspace(insert), ONE, pk, pk);
                if (pk == ROWS_PER_SSTABLE - 1 || pk == vectors.length - 1)
                    cluster.get(1).flush(KEYSPACE);
            }
        }
    }

    private void assertNearestRows(UpgradeableCluster cluster)
    {
        for (int pk : new int[]{ 0, ROWS_PER_SSTABLE - 1, ROWS_PER_SSTABLE, vectors.length - 1 })
        {
            String select = "SELECT pk FROM %s.t ORDER BY vec ANN OF " + Arrays.toString(vectors[pk]) + " LIMIT 1";
            Object[][] rows = cluster.coordinator(1).execute(withKeyspace(select), ONE);
            // the coordinator also returns the vector, which the query selects for ordering
            assertEquals(1, rows.length);
            assertEquals(pk, rows[0][0]);
        }
    }

    private static void awaitIndexQueryable(UpgradeableCluster cluster, String index)
    {
        await().atMost(1, TimeUnit.MINUTES).until(() -> {
            Object[][] rows = cluster.get(1).executeInternal("SELECT is_queryable, is_building FROM system_views.indexes " +
                                                             "WHERE keyspace_name = ? AND index_name = ?", KEYSPACE, index);
            return rows.length == 1 && Boolean.TRUE.equals(rows[0][0]) && Boolean.FALSE.equals(rows[0][1]);
        });
    }

    private static float[][] randomVectors(int count)
    {
        Random random = new Random(0);
        float[][] vectors = new float[count][8];
        for (float[] vector : vectors)
            for (int i = 0; i < vector.length; i++)
                vector[i] = random.nextFloat();
        return vectors;
    }
}
