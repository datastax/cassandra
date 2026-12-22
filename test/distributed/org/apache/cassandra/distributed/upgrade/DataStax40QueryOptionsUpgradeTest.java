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

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.config.CassandraRelevantProperties.ENABLE_NODELOCAL_QUERIES;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.NetworkTopology.dcAndRack;
import static org.apache.cassandra.distributed.shared.NetworkTopology.networkTopology;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * SAI optimizer options, which need DS 20, and GROUP BY functions, which DataStax 4.0 can't deserialize, while nodes of
 * this release in HCD_1 share the cluster with DataStax 4.0 nodes, on DS 12.
 */
public class DataStax40QueryOptionsUpgradeTest extends DataStax40UpgradeTestBase
{
    private static final String UNSUPPORTED = "SAI optimizer options are not supported in clusters below DS 20.";
    private static final String SELECT = "SELECT k FROM %s.t WHERE v = 1 WITH optimizer_options = {'intersection_clause_limit': '3'}";
    private static final String GROUP_BY_FUNCTION_UNSUPPORTED = "GROUP BY functions aren't supported while the query can contact nodes on a messaging version before 5.0";

    /**
     * dc1 runs this release and dc2 DataStax 4.0. The keyspace is only replicated in dc1, so every read is served
     * there, but a query that isn't LOCAL_* can contact dc2.
     */
    @Test
    public void testOptimizerOptionsWithDataStax40Datacenter() throws Throwable
    {
        try (UpgradeableCluster cluster = clusterBuilder(2, dataStax40Version())
                                          .withNodeIdTopology(networkTopology(2, node -> dcAndRack("dc" + node, "rack1")))
                                          .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1}");
            createTable(cluster);
            cluster.schemaChange("CREATE KEYSPACE both_dcs WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 1}");
            cluster.schemaChange("CREATE TABLE both_dcs.t (k int PRIMARY KEY)");
            restart(cluster, 1, CURRENT_VERSION, "HCD_1");

            // a read at ALL of a keyspace replicated in both datacenters connects node 1 to node 2 again
            cluster.coordinator(1).execute("SELECT * FROM both_dcs.t", ALL);

            try (com.datastax.driver.core.Cluster driver = driver(cluster.get(1).broadcastAddress());
                 Session session = driver.connect())
            {
                // one statement, checked at each execution with the consistency level of that execution
                PreparedStatement select = session.prepare(withKeyspace(SELECT));
                await().atMost(60, TimeUnit.SECONDS)
                       .untilAsserted(() -> assertThat(session.execute(select.bind().setConsistencyLevel(ConsistencyLevel.LOCAL_ONE)).all()).hasSize(1));
                assertThatThrownBy(() -> session.execute(select.bind().setConsistencyLevel(ConsistencyLevel.ONE)))
                .isInstanceOf(InvalidQueryException.class)
                .hasMessage(UNSUPPORTED);

                ((IInvokableInstance) cluster.get(1)).runOnInstance(() -> StorageService.instance.setNewFeaturePeerVersionCheck("none"));
                assertThat(session.execute(select.bind().setConsistencyLevel(ConsistencyLevel.ONE)).one().getInt("k")).isEqualTo(0);

                ((IInvokableInstance) cluster.get(1)).runOnInstance(() -> StorageService.instance.setNewFeaturePeerVersionCheck("messaging"));
                assertThatThrownBy(() -> session.execute(select.bind().setConsistencyLevel(ConsistencyLevel.ONE)))
                .isInstanceOf(InvalidQueryException.class)
                .hasMessage(UNSUPPORTED);
            }
        }
    }

    /**
     * Node 1 runs this release and node 2, in the same datacenter, DataStax 4.0: a NODE_LOCAL query only reads node 1.
     */
    @Test
    public void testOptimizerOptionsAtNodeLocal() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(ENABLE_NODELOCAL_QUERIES, true);
             UpgradeableCluster cluster = clusterBuilder(2, dataStax40Version()).start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            createTable(cluster);
            restart(cluster, 1, CURRENT_VERSION, "HCD_1");

            // a read at ALL connects node 1 to node 2 again
            cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t WHERE k = 0"), ALL);

            String select = withKeyspace(SELECT);
            await().atMost(60, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThatThrownBy(() -> cluster.coordinator(1).execute(select, ONE)).hasMessageContaining(UNSUPPORTED));
            // a NODE_LOCAL read runs on this node only, as a client's does
            assertThat(((IInvokableInstance) cluster.get(1)).callOnInstance(() -> QueryProcessor.process(select, org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL).size())).isEqualTo(1);
        }
    }

    /**
     * dc1 runs this release and dc2 DataStax 4.0. The keyspace is only replicated in dc1, so every read is served
     * there, but a query that isn't LOCAL_* can contact dc2.
     */
    @Test
    public void testGroupByFunctionWithDataStax40Datacenter() throws Throwable
    {
        try (UpgradeableCluster cluster = clusterBuilder(2, dataStax40Version())
                                          .withNodeIdTopology(networkTopology(2, node -> dcAndRack("dc" + node, "rack1")))
                                          .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1}");
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c timestamp, v int, PRIMARY KEY (k, c))"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (0, '2026-01-01 00:10:00+0000', 1)"), ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (0, '2026-01-01 00:20:00+0000', 2)"), ALL);
            restart(cluster, 1, CURRENT_VERSION, "HCD_1");

            String select = withKeyspace("SELECT k, sum(v) FROM %s.t WHERE k = 0 GROUP BY k, floor(c, 1h)");
            assertThatThrownBy(() -> cluster.coordinator(1).execute(select, ONE)).hasMessageContaining(GROUP_BY_FUNCTION_UNSUPPORTED);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, sum(v) FROM %s.t WHERE k = 0 GROUP BY k"), ONE), row(0, 3));
            assertRows(cluster.coordinator(1).execute(select, LOCAL_ONE), row(0, 3));

            ((IInvokableInstance) cluster.get(1)).runOnInstance(() -> StorageService.instance.setNewFeaturePeerVersionCheck("none"));
            assertRows(cluster.coordinator(1).execute(select, ONE), row(0, 3));

            ((IInvokableInstance) cluster.get(1)).runOnInstance(() -> StorageService.instance.setNewFeaturePeerVersionCheck("messaging"));
            assertThatThrownBy(() -> cluster.coordinator(1).execute(select, ONE)).hasMessageContaining(GROUP_BY_FUNCTION_UNSUPPORTED);
        }
    }

    private static void createTable(UpgradeableCluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t(v) USING 'StorageAttachedIndex'"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (0, 1)"), ALL);
        cluster.get(1).flush(KEYSPACE);
    }

    private static com.datastax.driver.core.Cluster driver(InetSocketAddress node)
    {
        InetSocketAddress address = new InetSocketAddress(node.getAddress(), 9042);
        return com.datastax.driver.core.Cluster.builder()
                                               .addContactPointsWithPorts(address)
                                               .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(), Collections.singletonList(address)))
                                               .build();
    }
}
