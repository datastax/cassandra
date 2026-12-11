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

package org.apache.cassandra.distributed.test.dsecompat;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.BATCH_STORE_REQ;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Logged and unlogged batches between HCD 1.2 nodes at messaging version 11 and nodes of this software in
 * the DSE 6 mode. Three nodes, node 1 upgraded first, then node 2; after each upgrade every node coordinates
 * batches that span the ring, on a keyspace with RF 3 and one with RF 2, so that the batchlog, its removal and the
 * batched mutations cross the version boundary in both directions.
 */
@Category(SlowDseUpgradeTests.class)
public class MixedModeBatchTest extends DseDialectTestBase
{
    private static final String KS2 = "ks_rf2";
    private static final int KEYS_PER_BATCH = 10;

    @Test
    public void batchesAcrossVersions() throws Throwable
    {
        dse6TestCase(3)
        .nodesToUpgrade(1, 2)
        .setup(cluster -> {
            cluster.schemaChange("CREATE KEYSPACE " + KS2 +
                                 " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            for (String ks : new String[]{ KEYSPACE, KS2 })
            {
                cluster.schemaChange("CREATE TABLE " + ks + ".names (k int PRIMARY KEY, v text)");
                cluster.schemaChange("CREATE TABLE " + ks +
                                     ".wide (k int, c int, s text static, v text, PRIMARY KEY (k, c))");
            }
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".cnt (k int PRIMARY KEY, c counter)");
        })
        .runAfterNodeUpgrade((cluster, upgraded) -> {
            for (int node = 1; node <= upgraded; node++)
                assertPeersAtDialect(cluster, node, cluster.size() - upgraded);
            for (int coordinator = 1; coordinator <= cluster.size(); coordinator++)
            {
                int base = upgraded * 100_000 + coordinator * 10_000;
                batches(cluster, coordinator, true, base, QUORUM);
                batches(cluster, coordinator, true, base + 1_000, ALL);
                batches(cluster, coordinator, false, base + 2_000, ONE);
                batches(cluster, coordinator, false, base + 3_000, ALL);
                counterBatch(cluster, coordinator, base + 4_000);
                failedBatchlogWrite(cluster, coordinator, base + 5_000);
            }
            // the batchlog entries of the successful logged batches are gone on every node, whatever version wrote them
            for (int node = 1; node <= cluster.size(); node++)
            {
                int n = node;
                awaitAsserted(() -> assertRows(cluster.get(n).executeInternal("SELECT count(*) FROM system.batches"),
                                               row(0L)));
            }
        })
        .run();
    }

    /** One batch per keyspace spanning the ring and two tables, then every replica checked with local queries. */
    private static void batches(UpgradeableCluster cluster, int coordinator, boolean logged, int base,
                                ConsistencyLevel cl)
    {
        for (String ks : new String[]{ KEYSPACE, KS2 })
        {
            // the rows the DELETE of the batch removes
            StringBuilder existing = new StringBuilder("BEGIN UNLOGGED BATCH\n");
            for (int i = 0; i < KEYS_PER_BATCH; i++)
                existing.append(String.format("INSERT INTO %s.wide (k, c, v) VALUES (%d, 0, 'old');%n", ks, base + i));
            cluster.coordinator(coordinator).execute(existing.append("APPLY BATCH").toString(), ALL);

            StringBuilder batch = new StringBuilder(logged ? "BEGIN BATCH\n" : "BEGIN UNLOGGED BATCH\n");
            for (int i = 0; i < KEYS_PER_BATCH; i++)
            {
                int k = base + i;
                batch.append(String.format("INSERT INTO %s.names (k, v) VALUES (%d, 'n%d');%n", ks, k, k));
                batch.append(String.format("INSERT INTO %s.wide (k, c, v) VALUES (%d, 1, 'w%d');%n", ks, k, k));
                batch.append(String.format("UPDATE %s.wide SET s = 's%d' WHERE k = %d;%n", ks, k, k));
                batch.append(String.format("DELETE FROM %s.wide WHERE k = %d AND c = 0;%n", ks, k));
            }
            cluster.coordinator(coordinator).execute(batch.append("APPLY BATCH").toString(), cl);

            int replicationFactor = ks.equals(KEYSPACE) ? 3 : 2;
            List<Set<Integer>> replicasOfKeys = replicas(cluster, ks, base);
            for (int i = 0; i < KEYS_PER_BATCH; i++)
            {
                int k = base + i;
                // every statement of the batch reached exactly the replicas of its key
                String names = "SELECT v FROM " + ks + ".names WHERE k = " + k;
                String wide = "SELECT c, s, v FROM " + ks + ".wide WHERE k = " + k;
                Set<Integer> replicas = replicasOfKeys.get(i);
                assertThat(replicas).as("replicas of key %s in %s", k, ks).hasSize(replicationFactor);
                awaitAsserted(() -> {
                    for (int node = 1; node <= cluster.size(); node++)
                    {
                        if (replicas.contains(node))
                        {
                            assertRows(cluster.get(node).executeInternal(names), row("n" + k));
                            assertRows(cluster.get(node).executeInternal(wide), row(1, "s" + k, "w" + k));
                        }
                        else
                        {
                            assertRows(cluster.get(node).executeInternal(names));
                            assertRows(cluster.get(node).executeInternal(wide));
                        }
                    }
                });
            }
        }
    }

    /**
     * The replicas of the keys {@code base} to {@code base + KEYS_PER_BATCH - 1} in ks (both tables share the
     * partition key), as node 1, upgraded first, sees them: one call into the node per batch.
     */
    private static List<Set<Integer>> replicas(UpgradeableCluster cluster, String ks, int base)
    {
        List<List<String>> endpointsOfKeys = ((IInvokableInstance) cluster.get(1)).callOnInstance(() -> {
            List<List<String>> all = new ArrayList<>();
            for (int i = 0; i < KEYS_PER_BATCH; i++)
            {
                List<String> endpoints = new ArrayList<>();
                for (InetAddress address : StorageService.instance.getNaturalEndpoints(ks, "names",
                                                                                        String.valueOf(base + i)))
                    endpoints.add(address.getHostAddress());
                all.add(endpoints);
            }
            return all;
        });
        List<Set<Integer>> replicasOfKeys = new ArrayList<>();
        for (int i = 0; i < KEYS_PER_BATCH; i++)
        {
            Set<String> endpoints = new HashSet<>(endpointsOfKeys.get(i));
            Set<Integer> replicas = new HashSet<>();
            for (int node = 1; node <= cluster.size(); node++)
                if (endpoints.contains(cluster.get(node).broadcastAddress().getAddress().getHostAddress()))
                    replicas.add(node);
            assertThat(replicas).as("nodes of the endpoints %s of key %s in %s", endpoints, base + i, ks)
                                .hasSize(endpoints.size());
            replicasOfKeys.add(replicas);
        }
        return replicasOfKeys;
    }

    /** A counter batch coordinated by each node, the counters read back from every replica. */
    private static void counterBatch(UpgradeableCluster cluster, int coordinator, int base)
    {
        StringBuilder batch = new StringBuilder("BEGIN COUNTER BATCH\n");
        for (int i = 0; i < KEYS_PER_BATCH; i++)
            batch.append(String.format("UPDATE %s.cnt SET c = c + %d WHERE k = %d;%n", KEYSPACE, i + 1, base + i));
        String statement = batch.append("APPLY BATCH").toString();
        cluster.coordinator(coordinator).execute(statement, QUORUM);
        cluster.coordinator(coordinator).execute(statement, ALL);
        for (int i = 0; i < KEYS_PER_BATCH; i++)
            assertOnEveryReplica(cluster, "SELECT c FROM " + KEYSPACE + ".cnt WHERE k = " + (base + i),
                                 row(2L * (i + 1)));
    }

    /**
     * A logged batch whose batchlog writes are all dropped times out before any of its mutations is sent, as in a
     * cluster of one version: the batchlog replicas of the other version are waited for, not skipped.
     */
    private static void failedBatchlogWrite(UpgradeableCluster cluster, int coordinator, int base)
    {
        cluster.filters().outbound().verbs(BATCH_STORE_REQ.id).drop();
        try
        {
            StringBuilder batch = new StringBuilder("BEGIN BATCH\n");
            for (int i = 0; i < KEYS_PER_BATCH; i++)
                batch.append(String.format("INSERT INTO %s.names (k, v) VALUES (%d, 'lost');%n", KEYSPACE, base + i));
            String statement = batch.append("APPLY BATCH").toString();
            assertThatThrownBy(() -> cluster.coordinator(coordinator).execute(statement, QUORUM))
            .satisfies(t -> assertThat(t.getClass().getSimpleName()).isEqualTo("WriteTimeoutException"));
        }
        finally
        {
            cluster.filters().reset();
        }
        String lost = "SELECT k FROM " + KEYSPACE + ".names WHERE k >= ? AND k < ? ALLOW FILTERING";
        for (int node = 1; node <= cluster.size(); node++)
            assertRows(cluster.get(node).executeInternal(lost, base, base + KEYS_PER_BATCH));
    }
}
