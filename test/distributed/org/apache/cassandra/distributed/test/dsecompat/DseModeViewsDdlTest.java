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

import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.dsecompat.DseFixtures.DseViewsNode;

import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOCOMPACTION_ON_STARTUP_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.test.dsecompat.DseModeToUpgradingTestBase.restart;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.cluster;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.dseRows;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.namedRows;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in DSE_6_8 on the files of a DSE 6.8 node with views of both formats reads and compacts them as DSE does and
 * refuses their schema changes, as every schema change in the mode; out of the mode it takes them.
 */
@Category(SlowDseUpgradeTests.class)
public class DseModeViewsDdlTest extends TestBaseImpl
{
    private static final String[] ALL_VIEWS = { "t1_v", "t1_keyonly", "t1_sub", "t1_filt", "t1_filt_sel", "t1_two",
                                                "t1_vf", "lt_v", "lt_sub", "lt_keyonly", "t2_keyonly", "t2_ti",
                                                "tg_sub", "tg_sel", "tadd_all", "tadd_sub", "tadd_a" };

    // refused in the DSE modes, as every schema change, and taken once the node runs UPGRADING
    private static final List<String> VIEW_CHANGES = List.of("ALTER TABLE v.tadd ADD m int",
                                                             "ALTER TABLE v.t1 WITH comment = 'changed'",
                                                             "ALTER MATERIALIZED VIEW v.t1_v WITH comment = 'changed'",
                                                             "ALTER TYPE v.addr ADD zip int",
                                                             "DROP MATERIALIZED VIEW v.rt1_vf",
                                                             "CREATE MATERIALIZED VIEW v.tadd_new AS " +
                                                             "SELECT k, c FROM v.tadd " +
                                                             "WHERE k IS NOT NULL AND c IS NOT NULL " +
                                                             "PRIMARY KEY (c, k)",
                                                             "DROP KEYSPACE v");

    @After
    public void clearTrieVersion()
    {
        // an instance in a DSE 6 mode sets it in the JVM it shares with the other instances
        TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
    }

    /**
     * A node in DSE_6_8 on the files of a DSE node with views of both formats reads and compacts the views as DSE does,
     * and refuses changes of views and of their base tables as every schema change; in UPGRADING it reads them alike
     * and takes the changes.
     */
    @Test
    public void testDseModes() throws Throwable
    {
        DseViewsNode dse = DseViewsNode.DSE_6_8_66;
        String mode = "DSE_6_8";
        try (WithProperties properties = new WithProperties().set(AUTOCOMPACTION_ON_STARTUP_ENABLED, false);
             Cluster cluster = cluster(dse, mode))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            Map<String, List<String>> dseRows = dseRows(dse);
            for (String view : ALL_VIEWS)
                assertThat(namedRows(cluster, view)).describedAs(view).isEqualTo(dseRows.get(view));
            assertRefusesViewChanges(cluster, mode);

            for (String view : ALL_VIEWS)
                node.forceCompact("v", view);
            for (String view : ALL_VIEWS)
                assertThat(namedRows(cluster, view)).describedAs(view).isEqualTo(dseRows.get(view));

            restart(node, "UPGRADING");
            for (String view : ALL_VIEWS)
                assertThat(namedRows(cluster, view)).describedAs(view).isEqualTo(dseRows.get(view));
            for (String change : VIEW_CHANGES)
                cluster.schemaChange(change);
        }
    }

    private static void assertRefusesViewChanges(Cluster cluster, String mode)
    {
        for (String change : VIEW_CHANGES)
            assertThatThrownBy(() -> cluster.coordinator(1).execute(change, ConsistencyLevel.ONE))
            .describedAs(change)
            .hasMessageContaining("storage_compatibility_mode " + mode + " refuses");
    }
}
