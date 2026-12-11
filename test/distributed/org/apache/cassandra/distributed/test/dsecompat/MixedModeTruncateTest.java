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

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.service.DseUpgradeGuards;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * TRUNCATE between HCD 1.2 nodes at messaging version 11 and nodes of this software in the DSE 6 mode. Three
 * nodes, node 1 upgraded first, then node 2; after each upgrade a table with RF 3 and one with RF 1, with rows both
 * in sstables and in memtables: an upgraded coordinator refuses the TRUNCATE and every row stays, unless allow_ddl is
 * set, and then empties every node; one through an HCD 1.2 coordinator, which the mode cannot refuse, empties every
 * node, which then takes writes again.
 */
@Category(SlowDseUpgradeTests.class)
public class MixedModeTruncateTest extends DseDialectTestBase
{
    private static final int HCD = 3;
    private static final String KS1 = "ks_rf1";
    private static final int ROWS = 50;

    @Test
    public void truncateAcrossVersions() throws Throwable
    {
        dse6TestCase(3)
        .nodesToUpgrade(1, 2)
        .setup(cluster -> {
            cluster.schemaChange("CREATE KEYSPACE " + KS1 + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (k int, c int, v text, PRIMARY KEY (k, c))");
            cluster.schemaChange("CREATE TABLE " + KS1 + ".t (k int, c int, v text, PRIMARY KEY (k, c))");
        })
        .runAfterNodeUpgrade((cluster, upgraded) -> {
            for (int node = 1; node <= upgraded; node++)
                assertPeersAtDialect(cluster, node, cluster.size() - upgraded);
            for (String ks : new String[]{ KEYSPACE, KS1 })
            {
                fill(cluster, ks, upgraded);
                long refusals = refusals(cluster, upgraded);
                assertThatThrownBy(() -> cluster.coordinator(upgraded).execute("TRUNCATE " + ks + ".t", ALL))
                .hasMessageContaining("refuses TRUNCATE: it is not available while the upgrade from DSE " +
                                      "is in progress");
                assertThat(refusals(cluster, upgraded)).isEqualTo(refusals + 1);
                assertReplicaRows(cluster, ks);
                // allow_ddl, a system property shared by the in-JVM instances, lifts the refusal: the upgraded
                // coordinator sends TRUNCATE_REQ to the HCD 1.2 peers too
                try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
                {
                    cluster.coordinator(upgraded).execute("TRUNCATE " + ks + ".t", ALL);
                }
                for (int node = 1; node <= cluster.size(); node++)
                    assertRows(cluster.get(node).executeInternal("SELECT count(*) FROM " + ks + ".t"), row(0L));
                assertThat(refusals(cluster, upgraded)).isEqualTo(refusals + 1);
                fill(cluster, ks, upgraded);
                cluster.coordinator(HCD).execute("TRUNCATE " + ks + ".t", ALL);
                for (int node = 1; node <= cluster.size(); node++)
                    assertRows(cluster.get(node).executeInternal("SELECT count(*) FROM " + ks + ".t"), row(0L));
                // the table takes writes again through the upgraded coordinator
                cluster.coordinator(upgraded).execute("INSERT INTO " + ks + ".t (k, c, v) VALUES (1, 1, 'after')", ALL);
                assertRows(cluster.coordinator(HCD).execute("SELECT v FROM " + ks + ".t WHERE k = 1", ALL),
                           row("after"));
                cluster.coordinator(HCD).execute("TRUNCATE " + ks + ".t", ALL);
            }
        })
        .run();
    }

    /** The first {@code ROWS / 2 + 1} rows flushed to sstables on every node, the others left in the memtables. */
    private static void fill(UpgradeableCluster cluster, String ks, int coordinator)
    {
        for (int i = 0; i < ROWS; i++)
        {
            cluster.coordinator(coordinator).execute("INSERT INTO " + ks + ".t (k, c, v) VALUES (?, ?, ?)", ALL, i % 10, i, "v" + i);
            if (i == ROWS / 2)
                for (int node = 1; node <= cluster.size(); node++)
                    cluster.get(node).flush(ks);
        }
        assertReplicaRows(cluster, ks);
    }

    private static long refusals(UpgradeableCluster cluster, int node)
    {
        IInvokableInstance upgraded = (IInvokableInstance) cluster.get(node);
        return upgraded.callOnInstance(() -> DseCompatRefusals.count(DseUpgradeGuards.TRUNCATE));
    }

    private static void assertReplicaRows(UpgradeableCluster cluster, String ks)
    {
        long total = 0;
        for (int node = 1; node <= cluster.size(); node++)
            total += (Long) cluster.get(node).executeInternal("SELECT count(*) FROM " + ks + ".t")[0][0];
        int replicationFactor = ks.equals(KS1) ? 1 : 3;
        if (total != (long) ROWS * replicationFactor)
            throw new AssertionError("expected " + ROWS * replicationFactor + " rows over the replicas of " + ks + ".t, found " + total);
    }
}
