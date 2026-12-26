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

package org.apache.cassandra.distributed.test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Views of DSE's format on nodes in NONE: each node keeps the base rows written to the partitions it replicates and the
 * view rows of its view partitions through a restart without a drain, a repair of a node that missed writes, nodetool
 * rebuild_view, a bootstrap and a decommission.
 */
public class DseFormatViewOperationsTest extends TestBaseImpl
{
    @Test
    public void testOperations() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("storage_compatibility_mode", "NONE")
                                                        .set("materialized_views_enabled", true)
                                                        .set("hinted_handoff_enabled", false))
                                      .start())
        {
            init(cluster, 3);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, a int, PRIMARY KEY (k, c))"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s.t_v AS SELECT k, c, v, a FROM %<s.t " +
                                              "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL " +
                                              "PRIMARY KEY (v, k, c)"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s.t_keyonly AS SELECT k, c FROM %<s.t " +
                                              "WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)"));
            cluster.get(1).runOnInstance(() -> {
                DseFormatViews.toDseFormat(KEYSPACE, "t_v");
                DseFormatViews.toDseFormat(KEYSPACE, "t_keyonly");
            });
            for (IInvokableInstance node : cluster)
                Util.spinAssertEquals(true,
                                      () -> node.callOnInstance(() -> Schema.instance.getView(KEYSPACE, "t_keyonly")
                                                                                     .isDseFormat()),
                                      60);

            Map<Integer, Object[]> expected = new TreeMap<>();
            write(cluster, expected, 1, 0, 20, ConsistencyLevel.ALL);
            assertViews(cluster, expected, 1, 2, 3);

            // a restart without a drain replays the base writes of the commit log into the views
            write(cluster, expected, 1, 20, 30, ConsistencyLevel.ALL);
            cluster.get(2).shutdown(false).get();
            cluster.get(2).startup();
            assertViews(cluster, expected, 2);

            // a repair streams the base rows a node missed through its views
            cluster.get(3).shutdown().get();
            write(cluster, expected, 1, 30, 40, ConsistencyLevel.QUORUM);
            cluster.get(3).startup();
            cluster.get(3).nodetoolResult("repair", "--full", KEYSPACE, "t").asserts().success();
            assertViews(cluster, expected, 3);

            // rebuild_view builds a view again from the node's base rows
            cluster.get(1).runOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_v").truncateBlocking());
            cluster.get(1).nodetoolResult("rebuild_view", KEYSPACE, "t", "t_v").asserts().success();
            assertViews(cluster, expected, 1);

            // a new node gets the view rows of its ranges, and so do the others when a node leaves
            IInstanceConfig config = cluster.newInstanceConfig();
            config.set("auto_bootstrap", true);
            IInvokableInstance added = cluster.bootstrap(config);
            added.startup();
            ClusterUtils.awaitRingJoin(cluster.get(1), added);
            assertViews(cluster, expected, 4);
            cluster.get(1).nodetoolResult("decommission", "--force").asserts().success();
            write(cluster, expected, 2, 40, 50, ConsistencyLevel.ALL);
            assertViews(cluster, expected, 2, 3, 4);
        }
    }

    /**
     * Writes the base rows of keys {@code from} to {@code to}, then moves the view key of the first, and records the
     * base rows in {@code expected}.
     */
    private static void write(Cluster cluster, Map<Integer, Object[]> expected, int coordinator, int from, int to,
                              ConsistencyLevel consistency)
    {
        for (int k = from; k < to; k++)
        {
            cluster.coordinator(coordinator).execute(withKeyspace("INSERT INTO %s.t (k, c, v, a) VALUES (?, ?, ?, ?)"),
                                                     consistency, k, k % 3, k * 10, k);
            expected.put(k, new Object[]{ k, k % 3, k * 10, k });
        }
        cluster.coordinator(coordinator).execute(withKeyspace("UPDATE %s.t SET v = ? WHERE k = ? AND c = ?"),
                                                 consistency, to * 100, from, from % 3);
        expected.put(from, new Object[]{ from, from % 3, to * 100, from });
    }

    /**
     * Each node, read alone, has the base rows written and the view rows they give of the partitions it replicates.
     */
    private static void assertViews(Cluster cluster, Map<Integer, Object[]> expected, int... nodes)
    {
        for (int node : nodes)
        {
            IInvokableInstance instance = cluster.get(node);
            Object[][] base = owned(instance, "t", 0, expected.values());
            Object[][] byV = owned(instance, "t_v", 2, expected.values());
            Object[][] keys = owned(instance, "t_keyonly", 1, expected.values());
            for (int i = 0; i < keys.length; i++)
                keys[i] = new Object[]{ keys[i][0], keys[i][1] };
            assertThat(Arrays.asList(instance.executeInternal(withKeyspace("SELECT k, c, v, a FROM %s.t"))))
                .describedAs("node " + node + " t")
                .containsExactlyInAnyOrder(base);
            await().atMost(1, MINUTES).untilAsserted(() -> {
                Object[][] rows = instance.executeInternal(withKeyspace("SELECT k, c, v, a FROM %s.t_v"));
                assertThat(Arrays.asList(rows)).describedAs("node " + node + " t_v").containsExactlyInAnyOrder(byV);
            });
            await().atMost(1, MINUTES).untilAsserted(() -> {
                Object[][] rows = instance.executeInternal(withKeyspace("SELECT k, c FROM %s.t_keyonly"));
                assertThat(Arrays.asList(rows)).describedAs("node " + node + " t_keyonly")
                                               .containsExactlyInAnyOrder(keys);
            });
        }
    }

    // the base rows whose partition of the table, keyed by their int column at partitionKey, the node replicates
    private static Object[][] owned(IInvokableInstance instance, String table, int partitionKey,
                                    Collection<Object[]> rows)
    {
        List<Integer> values = new ArrayList<>();
        for (Object[] row : rows)
            values.add((Integer) row[partitionKey]);
        List<Integer> owned = instance.callOnInstance(() -> {
            List<Integer> result = new ArrayList<>();
            for (int value : values)
            {
                if (StorageService.instance.getNaturalReplicasForToken(KEYSPACE, table, String.valueOf(value))
                                           .endpoints()
                                           .contains(FBUtilities.getBroadcastAddressAndPort()))
                    result.add(value);
            }
            return result;
        });
        List<Object[]> selected = new ArrayList<>();
        for (Object[] row : rows)
        {
            if (owned.contains((Integer) row[partitionKey]))
                selected.add(row);
        }
        return selected.toArray(new Object[0][]);
    }
}
