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

import org.junit.Test;

import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.PendingRangeCalculatorService;
import org.apache.cassandra.service.StorageService;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.BATCHLOG_REPLAY_TIMEOUT_IN_MS;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;

/**
 * Base writes to a table with a view whose base row is on node 1 and whose view row is on node 2, the paired view
 * replica.
 */
public class ViewPairedReplicaDownTest extends TestBaseImpl
{
    /**
     * A base write succeeds while the paired view replica is down: node 1 hints the view update, and the replica gets
     * it from the hint once it is back, before any batchlog replay.
     */
    @Test
    public void testBaseWriteWithPairedViewReplicaDown() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(BATCHLOG_REPLAY_TIMEOUT_IN_MS, MINUTES.toMillis(10));
             Cluster cluster = cluster(2, true))
        {
            int k = keyOwnedBy(cluster.get(1));
            int v = keyOwnedBy(cluster.get(2));

            cluster.get(2).shutdown().get();
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(2), "Down");
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ONE, k, v);
            await().atMost(1, MINUTES)
                   .until(() -> cluster.get(1).callOnInstance(() -> StorageMetrics.totalHints.getCount()) > 0);

            cluster.get(2).startup();
            String select = withKeyspace("SELECT k FROM %s.mv WHERE v = ?");
            await().atMost(1, MINUTES)
                   .untilAsserted(() -> assertRows(cluster.get(2).executeInternal(select, v), row(k)));
        }
    }

    /**
     * Without hints, the view update for a paired view replica that misses it stays in the base replica's batchlog
     * when a pending view replica acknowledges it, and reaches the paired view replica on batchlog replay.
     */
    @Test
    public void testPendingViewReplicaAcknowledgementKeepsBatchlogEntry() throws Throwable
    {
        try (Cluster cluster = cluster(3, false))
        {
            int k = keyOwnedBy(cluster.get(1));
            int v = keyOwnedBy(cluster.get(2));

            // node 2 is leaving for node 1, which makes node 3 a pending replica of the view row
            cluster.get(1).acceptsOnInstance((InetSocketAddress endpoint) -> {
                StorageService.instance.getTokenMetadata()
                              .addLeavingEndpoint(InetAddressAndPort.getByAddressOverrideDefaults(endpoint.getAddress(),
                                                                                                  endpoint.getPort()));
                PendingRangeCalculatorService.instance.update();
                PendingRangeCalculatorService.instance.blockUntilFinished();
            }).accept(cluster.get(2).broadcastAddress());

            IMessageFilters.Filter missed = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(2).drop();
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ONE, k, v);
            String select = withKeyspace("SELECT k FROM %s.mv WHERE v = ?");
            await().atMost(1, MINUTES)
                   .untilAsserted(() -> assertRows(cluster.get(3).executeInternal(select, v), row(k)));
            missed.off();
            await().atMost(1, MINUTES)
                   .untilAsserted(() -> {
                       cluster.get(1).runOnInstance(() -> {
                           try
                           {
                               BatchlogManager.instance.forceBatchlogReplay();
                           }
                           catch (Exception e)
                           {
                               throw new RuntimeException(e);
                           }
                       });
                       assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT k FROM %s.mv WHERE v = ?"), v),
                                  row(k));
                   });
        }
    }

    private static Cluster cluster(int nodes, boolean hints) throws Throwable
    {
        Cluster cluster = init(Cluster.build(nodes)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("materialized_views_enabled", true)
                                                        .set("hinted_handoff_enabled", hints)
                                                        .set("write_request_timeout", "1000ms"))
                                      .start(), 1);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
        cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %<s.t WHERE k IS NOT NULL " +
                                          "AND v IS NOT NULL PRIMARY KEY (v, k)"));
        return cluster;
    }

    private static int keyOwnedBy(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            int key = 0;
            while (StorageService.instance.getNaturalReplicasForToken(KEYSPACE, "t",
                                                                      String.valueOf(key)).selfIfPresent() == null)
                key++;
            return key;
        });
    }
}
