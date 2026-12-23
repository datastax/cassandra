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

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.db.view.ViewUtils;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A base replica sends the deletions of old entries of views in DSE's format, and every update of these views from base
 * writes that don't use paired view replication, such as read repair and hints, to every replica of the view, as DSE
 * does; it sends their other updates, and every update of other views, to its paired view replica.
 */
public class DseFormatViewRoutingTest extends TestBaseImpl
{
    @Test
    public void testRouting() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(4)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("materialized_views_enabled", true)
                                                                       .set("hinted_handoff_enabled", false)
                                                                       .set("write_request_timeout", "10s"))
                                           .start(), 2))
        {
            createViews(cluster);

            // a base key and view keys whose replicas are four different nodes
            int[] keys = disjointKeys(cluster);
            int k = keys[0], viewKey = keys[1], newKey = keys[2];
            List<Integer> base = replicas(cluster, k);
            List<Integer> views = replicas(cluster, viewKey);
            String insert = withKeyspace("INSERT INTO %s.t (k, c, v, b) VALUES (?, ?, ?, 1)");
            String move = withKeyspace("UPDATE %s.t SET v = ? WHERE k = ? AND c = ?");

            // the second base replica misses a move of the row: the deletion of its old entry in dse_v reaches every
            // view replica, the one in mainline_v the paired view replica only
            cluster.coordinator(base.get(0)).execute(insert, ConsistencyLevel.ALL, k, 1, viewKey);
            Util.spinAssertEquals(2, () -> countViewRows(cluster, views, "dse_v", viewKey, 1), 60);
            Util.spinAssertEquals(2, () -> countViewRows(cluster, views, "mainline_v", viewKey, 1), 60);
            IMessageFilters.Filter baseMissed = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(base.get(0))
                                                       .to(base.get(1)).drop();
            cluster.coordinator(base.get(0)).execute(move, ConsistencyLevel.ONE, newKey, k, 1);
            awaitEmptyBatchlog(cluster, base.get(0));
            assertThat(countViewRows(cluster, views, "dse_v", viewKey, 1)).isZero();
            assertThat(countViewRows(cluster, views, "mainline_v", viewKey, 1)).isEqualTo(1);

            // a base row only the first base replica has, whose view updates are lost: a base read repair writes it to
            // the second base replica, whose updates of dse_v reach every view replica, those of mainline_v its paired
            // view replica only
            List<IMessageFilters.Filter> viewsMissed = new ArrayList<>();
            for (int view : views)
                viewsMissed.add(cluster.filters().verbs(Verb.MUTATION_REQ.id).from(base.get(0)).to(view).drop());
            cluster.coordinator(base.get(0)).execute(insert, ConsistencyLevel.ONE, k, 2, viewKey);
            cluster.coordinator(base.get(0))
                   .execute(withKeyspace("SELECT * FROM %s.t WHERE k = ? AND c = ?"), ConsistencyLevel.ALL, k, 2);
            awaitEmptyBatchlog(cluster, base.get(1));
            assertThat(countViewRows(cluster, views, "dse_v", viewKey, 2)).isEqualTo(2);
            assertThat(countViewRows(cluster, views, "mainline_v", viewKey, 2)).isEqualTo(1);
            baseMissed.off();
            viewsMissed.forEach(IMessageFilters.Filter::off);

            // a base write to one base replica deletes the old entry of dse_v, which the view replica it isn't paired
            // with misses and the other acknowledges: the base replica's batchlog keeps the deletion and replays it
            cluster.coordinator(base.get(0)).execute(insert, ConsistencyLevel.ALL, k, 3, viewKey);
            Util.spinAssertEquals(2, () -> countViewRows(cluster, views, "dse_v", viewKey, 3), 60);
            int paired = pairedViewReplica(cluster, base.get(0), k, viewKey);
            int unpaired = views.get(0) == paired ? views.get(1) : views.get(0);
            IMessageFilters.Filter missed = cluster.filters()
                                                   .verbs(Verb.MUTATION_REQ.id)
                                                   .from(base.get(0))
                                                   .to(unpaired)
                                                   .drop();
            cluster.get(base.get(0)).executeInternal(withKeyspace("DELETE v FROM %s.t WHERE k = ? AND c = ?"), k, 3);
            Util.spinAssertEquals(0, () -> countViewRows(cluster, List.of(paired), "dse_v", viewKey, 3), 30);
            assertThat(countViewRows(cluster, List.of(unpaired), "dse_v", viewKey, 3)).isEqualTo(1);
            missed.off();
            await().atMost(1, MINUTES).untilAsserted(() -> {
                cluster.get(base.get(0)).runOnInstance(() -> {
                    try
                    {
                        BatchlogManager.instance.forceBatchlogReplay();
                    }
                    catch (Exception e)
                    {
                        throw new RuntimeException(e);
                    }
                });
                assertThat(countViewRows(cluster, views, "dse_v", viewKey, 3)).isZero();
            });
        }
    }

    /**
     * The view updates of a base write that a base replica gets from a hint reach the replicas of the view in DSE's
     * format in both data centers, and the paired replica of the other view.
     */
    @Test
    public void testHintWithTwoDataCenters() throws Throwable
    {
        try (Cluster cluster = Cluster.build(4)
                                      .withRacks(2, 1, 2)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("materialized_views_enabled", true))
                                      .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = " +
                                              "{'class': 'NetworkTopologyStrategy', " +
                                              "'datacenter1': 1, 'datacenter2': 1}"));
            createViews(cluster);
            int[] keys = disjointKeys(cluster);
            int k = keys[0], viewKey = keys[1];
            List<Integer> base = replicas(cluster, k);
            List<Integer> views = replicas(cluster, viewKey);
            int source = base.get(0), hinted = base.get(1);
            String insert = withKeyspace("INSERT INTO %s.t (k, c, v, b) VALUES (?, ?, ?, 1)");

            // the view updates of the first base replica are lost
            cluster.filters().verbs(Verb.MUTATION_REQ.id, Verb.HINT_REQ.id)
                   .from(source).to(views.get(0), views.get(1)).drop();
            cluster.filters().verbs(Verb.MUTATION_REQ.id).from(source).to(hinted).drop();
            cluster.coordinator(source).execute(insert, ConsistencyLevel.ONE, k, 1, viewKey);
            await().atMost(2, MINUTES)
                   .until(() -> cluster.get(hinted).executeInternal(withKeyspace("SELECT * FROM %s.t")).length == 1);
            awaitEmptyBatchlog(cluster, hinted);
            assertThat(countViewRows(cluster, views, "dse_v", viewKey, 1)).isEqualTo(2);
            int paired = pairedViewReplica(cluster, hinted, k, viewKey);
            assertThat(countViewRows(cluster, List.of(paired), "mainline_v", viewKey, 1)).isEqualTo(1);
            assertThat(countViewRows(cluster, views, "mainline_v", viewKey, 1)).isEqualTo(1);
        }
    }

    // a base table with a view in DSE's format and one in this release's
    private static void createViews(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, b int, PRIMARY KEY (k, c))"));
        for (String view : new String[]{ "dse_v", "mainline_v" })
            cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %1$s.%2$s AS " +
                                               "SELECT k, c, v, b FROM %1$s.t " +
                                               "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL " +
                                               "PRIMARY KEY (v, k, c)",
                                               KEYSPACE,
                                               view));
        cluster.get(1).runOnInstance(() -> DseFormatViews.toDseFormat(KEYSPACE, "dse_v"));
        for (IInvokableInstance node : cluster)
            Util.spinAssertEquals(true,
                                  () -> node.callOnInstance(() -> Keyspace.open(KEYSPACE)
                                                                          .viewManager
                                                                          .getByName("dse_v")
                                                                          .getDefinition()
                                                                          .isDseFormat()),
                                  60);
        // a node that shuts down first runs the view builds it has queued
        for (IInvokableInstance node : cluster)
            Util.spinAssertEquals(true,
                                  () -> node.callOnInstance(() -> SystemKeyspace.isViewBuilt(KEYSPACE, "dse_v") &&
                                                                  SystemKeyspace.isViewBuilt(KEYSPACE, "mainline_v")),
                                  60);
    }

    // waits until the node's view updates are acknowledged
    private static void awaitEmptyBatchlog(Cluster cluster, int node)
    {
        await().atMost(1, MINUTES)
               .until(() -> cluster.get(node).executeInternal("SELECT id FROM system.batches").length == 0);
    }

    // the view replicas that have a live row of the view for base row c at viewKey
    private static int countViewRows(Cluster cluster, List<Integer> views, String view, int viewKey, int c)
    {
        int count = 0;
        for (int node : views)
        {
            String query = String.format("SELECT * FROM %s.%s WHERE v = %d AND c = %d ALLOW FILTERING",
                                         KEYSPACE, view, viewKey, c);
            if (cluster.get(node).executeInternal(query).length > 0)
                count++;
        }
        return count;
    }

    // a base partition key and two view partition keys, the replicas of each disjoint from those of the base key
    private static int[] disjointKeys(Cluster cluster)
    {
        for (int k = 0; k < 1000; k++)
        {
            List<Integer> base = replicas(cluster, k);
            int viewKey = -1;
            for (int v = 1000; v < 3000; v++)
            {
                if (replicas(cluster, v).stream().noneMatch(base::contains))
                {
                    if (viewKey < 0)
                        viewKey = v;
                    else
                        return new int[]{ k, viewKey, v };
                }
            }
        }
        throw new AssertionError("no keys found");
    }

    // the nodes that replicate an int partition key of the keyspace
    private static List<Integer> replicas(Cluster cluster, int key)
    {
        List<InetSocketAddress> addresses = cluster.get(1).callOnInstance(() -> {
            List<InetSocketAddress> result = new ArrayList<>();
            for (Replica replica : StorageService.instance.getNaturalReplicasForToken(KEYSPACE, "t",
                                                                                      String.valueOf(key)))
                result.add(new InetSocketAddress(replica.endpoint().getAddress(), replica.endpoint().getPort()));
            return result;
        });
        List<Integer> nodes = new ArrayList<>();
        for (InetSocketAddress address : addresses)
            nodes.add(node(cluster, address));
        return nodes;
    }

    // the view replica that a base replica pairs with for an int base key and an int view key
    private static int pairedViewReplica(Cluster cluster, int baseNode, int key, int viewKey)
    {
        return node(cluster, cluster.get(baseNode).callOnInstance(() -> {
            IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
            Token viewToken = partitioner.getToken(Int32Type.instance.decompose(viewKey));
            Replica replica = ViewUtils.getViewNaturalEndpoint(Keyspace.open(KEYSPACE).getReplicationStrategy(),
                                                               partitioner.getToken(Int32Type.instance.decompose(key)),
                                                               viewToken).get();
            return new InetSocketAddress(replica.endpoint().getAddress(), replica.endpoint().getPort());
        }));
    }

    private static int node(Cluster cluster, InetSocketAddress address)
    {
        for (int i = 1; i <= cluster.size(); i++)
        {
            if (cluster.get(i).broadcastAddress().equals(address))
                return i;
        }
        throw new AssertionError("no node at " + address);
    }
}
