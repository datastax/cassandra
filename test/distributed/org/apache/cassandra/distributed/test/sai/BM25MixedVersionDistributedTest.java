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

package org.apache.cassandra.distributed.test.sai;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_BM25_COMPUTE_EC_TERM_COUNT;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class BM25MixedVersionDistributedTest extends TestBaseImpl
{
    @Test
    public void testRankingAcrossReplicas() throws Throwable
    {
        // Partition k belongs to node k.
        try (WithProperties ignored = new WithProperties(SAI_BM25_COMPUTE_EC_TERM_COUNT.getKey(), "true");
             Cluster cluster = init(Cluster.build(2)
                                           .withTokenCount(1)
                                           .withTokenSupplier(node -> Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(node)).getLongValue())
                                           .withDataDirCount(1)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .start(), 1))
        {
            cluster.get(1).runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.EC));
            cluster.get(2).runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.GA));
            String table = KEYSPACE + ".docs";
            cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, v text, PRIMARY KEY (k, c))");
            cluster.schemaChange("CREATE CUSTOM INDEX ON " + table + "(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            SAIUtil.waitForIndexQueryableOnFirstNode(cluster, KEYSPACE);

            var coordinator = cluster.coordinator(1);
            String insert = "INSERT INTO " + table + " (k, c, v) VALUES (?, ?, ?)";
            for (int k = 1; k <= 2; k++)
                for (int c = 0; c < 5; c++)
                    coordinator.execute(insert, ConsistencyLevel.ONE, k, c, "orange");
            cluster.forEach(i -> i.flush(KEYSPACE));

            cluster.get(1).runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.GA));
            coordinator.execute(insert, ConsistencyLevel.ONE, 1, 5, "apple f1 f2 f3 f4 f5 f6 f7 f8 f9");
            coordinator.execute(insert, ConsistencyLevel.ONE, 2, 5, "apple apple f2 f3 f4 f5 f6 f7 f8 f9");
            cluster.forEach(i -> i.flush(KEYSPACE));

            String select = "SELECT k FROM " + table + " ORDER BY v BM25 OF 'apple' LIMIT 2";
            Object[][] mixed = coordinator.execute(select, ConsistencyLevel.ONE);
            cluster.get(1).forceCompact(KEYSPACE, "docs");
            Object[][] allGa = coordinator.execute(select, ConsistencyLevel.ONE);
            assertRows(keys(allGa), row(2), row(1));
            assertRows(keys(mixed), keys(allGa));
        }
    }

    // The rows also have the BM25 score
    private static Object[][] keys(Object[][] rows)
    {
        Object[][] keys = new Object[rows.length][];
        for (int i = 0; i < rows.length; i++)
            keys[i] = new Object[]{ rows[i][0] };
        return keys;
    }
}
