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

import java.math.BigDecimal;
import java.util.function.Consumer;

import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.gms.Gossiper;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.dsecompat.DseModeToUpgradingTestBase.restart;

/**
 * Views in DSE's format on a node in UPGRADING and one in DSE_6_8, which give the view rows of the same base writes
 * different cells, and on both nodes in UPGRADING, before and after a repair.
 */
@Category(SlowDseUpgradeTests.class)
public class DseModeMixedViewsTest extends TestBaseImpl
{
    private static final String BY_V = withKeyspace("SELECT k, v, b FROM %s.t_v");
    private static final String BY_D = withKeyspace("SELECT k, b FROM %s.t_d");

    @After
    public void clearTrieVersion()
    {
        // an instance in a DSE 6 mode sets it in the JVM it shares with the other instances
        TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
    }

    @Test
    public void testRepairOfRowsWrittenUnderBothRules() throws Throwable
    {
        Consumer<Cluster.Builder> views = builder ->
            builder.appendConfig(config -> config.set("materialized_views_enabled", true));
        try (Cluster cluster = Dse6GuardsTest.formerDseNodes(2, views, DseModeMixedViewsTest::createSchema))
        {
            IInvokableInstance first = cluster.get(1);
            IInvokableInstance second = cluster.get(2);
            restart(first, "UPGRADING");
            awaitBothAlive(cluster);

            // through each coordinator, a view key column set to an empty value over its deleted value, and one set
            // again to an equal value written differently
            for (int k = 1; k <= 3; k++)
            {
                String insert = "INSERT INTO %s.t (k, c, ";
                String where = " WHERE k = ? AND c = ";
                for (String write : new String[]{ insert + "v, b) VALUES (?, 1, 'x', 10) USING TIMESTAMP 10",
                                                  "DELETE v FROM %s.t USING TIMESTAMP 20" + where + 1,
                                                  "UPDATE %s.t USING TIMESTAMP 30 SET v = ''" + where + 1,
                                                  insert + "d, b) VALUES (?, 2, 1.0, 10) USING TIMESTAMP 10",
                                                  "UPDATE %s.t USING TIMESTAMP 20 SET d = 1.00" + where + 2 })
                    cluster.coordinator(k == 2 ? 2 : 1).execute(withKeyspace(write), ConsistencyLevel.ALL, k);
            }
            // the deletions of old entries go to both nodes after the write
            for (IInvokableInstance node : cluster)
                Util.spinAssertEquals(0, () -> node.executeInternal("SELECT id FROM system.batches").length, 60);
            assertRows(first.executeInternal(BY_V), row(1, "", 10), row(2, "", 10), row(3, "", 10));
            assertRows(first.executeInternal(BY_D), row(1, 10), row(2, 10), row(3, 10));
            assertRows(second.executeInternal(BY_V), row(1, "", null), row(2, "", null), row(3, "", null));
            assertRows(second.executeInternal(BY_D));

            // a read of both nodes gives the rows as the node in UPGRADING has them, and repairs them
            for (int k = 1; k <= 2; k++)
            {
                assertRows(cluster.coordinator(k).execute(BY_V + " WHERE k = ?", ConsistencyLevel.ALL, k),
                           row(k, "", 10));
                assertRows(cluster.coordinator(k).execute(BY_D + " WHERE k = ?", ConsistencyLevel.ALL, k),
                           row(k, 10));
            }

            // the repair does the rows no read repaired, those of k = 3
            restart(second, "UPGRADING");
            awaitBothAlive(cluster);
            assertRows(second.executeInternal(BY_V), row(1, "", 10), row(2, "", 10), row(3, "", null));
            assertRows(second.executeInternal(BY_D), row(1, 10), row(2, 10));
            first.nodetoolResult("repair", "-full", KEYSPACE).asserts().success();
            for (IInvokableInstance node : cluster)
            {
                assertRows(node.executeInternal(BY_V), row(1, "", 10), row(2, "", 10), row(3, "", 10));
                assertRows(node.executeInternal(BY_D), row(1, 10), row(2, 10), row(3, 10));
                assertRows(node.executeInternal(withKeyspace("SELECT d, k, b FROM %s.t_partition_d")),
                           row(new BigDecimal("1.00"), 1, 10), row(new BigDecimal("1.00"), 2, 10),
                           row(new BigDecimal("1.00"), 3, 10));
            }
        }
    }

    private static void awaitBothAlive(Cluster cluster)
    {
        for (IInvokableInstance node : cluster)
            Util.spinAssertEquals(2, () -> node.callOnInstance(() -> Gossiper.instance.getLiveMembers().size()), 60);
    }

    private static void createSchema(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v text, d decimal, b int, " +
                                          "PRIMARY KEY (k, c))"));
        createView(cluster, "t_v", "v", "k, c, v");
        createView(cluster, "t_d", "d", "k, c, d");
        createView(cluster, "t_partition_d", "d", "d, k, c");
    }

    private static void createView(Cluster cluster, String view, String column, String primaryKey)
    {
        cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %1$s.%2$s AS SELECT k, c, %3$s, b FROM %1$s.t " +
                                           "WHERE k IS NOT NULL AND c IS NOT NULL AND %3$s IS NOT NULL " +
                                           "PRIMARY KEY (%4$s)",
                                           KEYSPACE, view, column, primaryKey));
        cluster.get(1).runOnInstance(() -> DseFormatViews.toDseFormat(KEYSPACE, view));
        for (IInvokableInstance node : cluster)
            Util.spinAssertEquals(true,
                                  () -> node.callOnInstance(() -> Keyspace.open(KEYSPACE)
                                                                          .viewManager
                                                                          .getByName(view)
                                                                          .getDefinition()
                                                                          .isDseFormat()),
                                  60);
    }
}
