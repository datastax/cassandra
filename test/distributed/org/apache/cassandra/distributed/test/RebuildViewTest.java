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

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * nodetool rebuild_view builds the views of a table again from the node's base data, without removing their rows.
 */
public class RebuildViewTest extends TestBaseImpl
{
    @Test
    public void testRebuildView() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("materialized_views_enabled", true))
                                           .start()))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.plain (k int PRIMARY KEY)"));
            for (String view : new String[]{ "mv1", "mv2" })
                cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s." + view + " AS SELECT * FROM %<s.t " +
                                                  "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)"));
            for (int k = 0; k < 3; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ALL, k, k * 10);

            // the views lose their rows on this node, and mv1 is built again; rows read in the token order of v
            node.runOnInstance(() -> {
                Keyspace.open(KEYSPACE).getColumnFamilyStore("mv1").truncateBlocking();
                Keyspace.open(KEYSPACE).getColumnFamilyStore("mv2").truncateBlocking();
            });
            NodeToolResult result = node.nodetoolResult("rebuild_view", KEYSPACE, "t", "mv1");
            result.asserts().success();
            assertThat(result.getStdout()).contains("Start rebuilding 1 materialized views: [" + KEYSPACE + ".mv1]");
            await().atMost(1, MINUTES)
                   .untilAsserted(() -> assertRows(node.executeInternal(withKeyspace("SELECT k, v FROM %s.mv1")),
                                                   row(1, 10), row(0, 0), row(2, 20)));
            assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.mv2")));

            // every view of the table, keeping the rows a view has, also one without a base row
            node.runOnInstance(() -> {
                TableMetadata mv1 = Schema.instance.getTableMetadata(KEYSPACE, "mv1");
                Row.Builder row = BTreeRow.unsortedBuilder();
                row.newRow(Clustering.make(Int32Type.instance.decompose(99)));
                row.addPrimaryKeyLivenessInfo(LivenessInfo.create(FBUtilities.timestampMicros(),
                                                                  FBUtilities.nowInSeconds()));
                DecoratedKey key = mv1.partitioner.decorateKey(Int32Type.instance.decompose(990));
                new Mutation(PartitionUpdate.singleRowUpdate(mv1, key, row.build())).apply();
            });
            node.nodetoolResult("rebuild_view", KEYSPACE, "t").asserts().success();
            await().atMost(1, MINUTES)
                   .until(() -> node.callOnInstance(() -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv1") &&
                                                          SystemKeyspace.isViewBuilt(KEYSPACE, "mv2")));
            for (String view : new String[]{ "mv1", "mv2" })
            {
                for (int k = 0; k < 3; k++)
                    assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s." + view + " WHERE v = ?"), k * 10),
                               row(k));
            }
            assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.mv1 WHERE v = 990")), row(99));
            // a JMX client's null list of views
            assertThat(node.callOnInstance(() -> StorageService.instance.rebuildMaterializedView(KEYSPACE, "t", null)))
                .startsWith("Start rebuilding 2 materialized views: ").contains(KEYSPACE + ".mv1", KEYSPACE + ".mv2");

            node.nodetoolResult("rebuild_view", KEYSPACE, "nosuch").asserts().failure().errorContains("Unknown table");
            node.nodetoolResult("rebuild_view", KEYSPACE, "mv1").asserts().failure()
                .errorContains("Expected table name, but got materialized view: mv1");
            node.nodetoolResult("rebuild_view", KEYSPACE, "t", "nosuch").asserts().failure()
                .errorContains("doesn't have materialized view nosuch");
            node.nodetoolResult("rebuild_view", KEYSPACE, "plain").asserts().failure()
                .errorContains("No views to rebuild.");

            String mode = node.callOnInstance(() -> DatabaseDescriptor.getStorageCompatibilityMode().name());
            node.runOnInstance(() -> DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8));
            try
            {
                node.nodetoolResult("rebuild_view", KEYSPACE, "t").asserts().failure()
                    .errorContains("refuses rebuild_view: " +
                                   "it is not available while the upgrade from DSE is in progress");
            }
            finally
            {
                node.runOnInstance(() -> {
                    DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.valueOf(mode));
                });
            }
        }
    }
}
