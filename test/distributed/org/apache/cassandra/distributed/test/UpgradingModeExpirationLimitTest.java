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

import org.junit.Test;

import org.apache.cassandra.cql3.Attributes;
import org.apache.cassandra.db.ExpirationDateOverflowHandling;
import org.apache.cassandra.db.ExpirationDateOverflowHandling.ExpirationDateOverflowPolicy;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;

import static org.apache.cassandra.db.rows.CellData.MAX_DELETION_TIME_2038_LEGACY_CAP;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The limit of expiration times with the nodes in different storage compatibility modes: a node in UPGRADING gives no
 * cell an expiration time past 2038, as a node in HCD_1, which cannot store one; a node in NONE does, and a node in
 * UPGRADING stores and reads it.
 */
public class UpgradingModeExpirationLimitTest extends TestBaseImpl
{
    private static final int TTL_15_YEARS = 15 * 365 * 24 * 3600;
    private static final String REFUSED = "exceeds maximum supported expiration date of 2038-01-19T03:14:06+00:00";

    /** A TTL past 2038 is refused or capped through an UPGRADING coordinator, and an HCD_1 replica replays it. */
    @Test
    public void testLongTtlThroughUpgradingCoordinator() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("storage_compatibility_mode", "HCD_1"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            restart(cluster, 1, "UPGRADING");

            String insert = withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?) USING TTL " + TTL_15_YEARS);
            for (int coordinator = 1; coordinator <= 2; coordinator++)
            {
                int node = coordinator;
                assertThatThrownBy(() -> cluster.coordinator(node).execute(insert, ConsistencyLevel.ALL, node, node))
                .describedAs("coordinator %d", node)
                .hasMessageContaining(REFUSED);
            }

            cluster.get(1).runOnInstance(() -> ExpirationDateOverflowHandling.policy =
                                               ExpirationDateOverflowPolicy.CAP);
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, 1, 1);

            // the HCD_1 replica replays the write from its commit log, then holds the capped expiration time
            restart(cluster, 2, "HCD_1");
            for (IInvokableInstance replica : cluster)
            {
                long now = currentTimeMillis() / 1000;
                Object[][] rows = replica.executeInternal(withKeyspace("SELECT v, ttl(v) FROM %s.t WHERE k = 1"));
                assertThat(rows).hasDimensions(1, 2);
                assertThat(rows[0][0]).isEqualTo(1);
                assertThat(now + (Integer) rows[0][1]).isLessThanOrEqualTo(MAX_DELETION_TIME_2038_LEGACY_CAP);
            }
        }
    }

    /**
     * A TTL past 2038 through a NONE coordinator reaches an UPGRADING replica, which replays it from its commit log and
     * keeps it through a flush and a compaction; the same TTL through the UPGRADING node is refused.
     */
    @Test
    public void testLongTtlThroughNoneCoordinatorToUpgradingReplica() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("storage_compatibility_mode", "UPGRADING"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            restart(cluster, 1, "NONE");

            String insert = withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?) USING TTL " + Attributes.MAX_TTL);
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL, 1, 1);

            restart(cluster, 2, "UPGRADING");
            cluster.get(2).flush(KEYSPACE);
            cluster.get(2).forceCompact(KEYSPACE, "t");
            for (IInvokableInstance replica : cluster)
            {
                Object[][] rows = replica.executeInternal(withKeyspace("SELECT v, ttl(v) FROM %s.t WHERE k = 1"));
                assertThat(rows).hasDimensions(1, 2);
                assertThat(rows[0][0]).isEqualTo(1);
                assertThat((Integer) rows[0][1]).isBetween(Attributes.MAX_TTL - 300, Attributes.MAX_TTL);
            }

            assertThatThrownBy(() -> cluster.coordinator(2).execute(insert, ConsistencyLevel.ALL, 2, 2))
            .hasMessageContaining(REFUSED);
        }
    }

    /** Restarts the node, without a drain, in {@code mode}, and waits until the ring sees every node up. */
    private static void restart(Cluster cluster, int node, String mode) throws Exception
    {
        IInvokableInstance instance = cluster.get(node);
        instance.shutdown().get();
        instance.config().set("storage_compatibility_mode", mode);
        instance.startup();
        for (IInvokableInstance i : cluster)
            ClusterUtils.awaitRingHealthy(i);
    }
}
