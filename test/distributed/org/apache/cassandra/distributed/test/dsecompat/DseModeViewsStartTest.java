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

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseViewsNode;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.concurrent.Ref;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOCOMPACTION_ON_STARTUP_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.dsecompat.DseModeToUpgradingTestBase.restart;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.cluster;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.waitForViewMutations;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Starts of nodes in a DSE mode with the views of a DSE node: two nodes restarted one at a time through UPGRADING and
 * NONE agree on the schema, and a node refuses to start with views it doesn't maintain as DSE did.
 */
@Category(SlowDseUpgradeTests.class)
public class DseModeViewsStartTest extends TestBaseImpl
{
    @After
    public void clearTrieVersion()
    {
        // an instance in a DSE 6 mode sets it in the JVM it shares with the other instances
        TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
    }

    /**
     * Two former DSE nodes in DSE_6_8 given the schema and built views of a DSE node with views restart one at a time
     * to UPGRADING, then to NONE, and agree on the schema version after each restart.
     */
    @Test
    public void testRollingRestarts() throws Throwable
    {
        Path fixture = DseFixtures.viewsNodeDirectory(DseViewsNode.DSE_6_8_66);
        try (Cluster cluster = Dse6GuardsTest.formerDseNodes(2, builder -> {}))
        {
            for (IInvokableInstance node : cluster)
            {
                node.shutdown().get();
                Path data = Paths.get(((String[]) node.config().get("data_file_directories"))[0]);
                Path schema = data.resolve(SchemaConstants.SCHEMA_KEYSPACE_NAME);
                FileUtils.deleteDirectory(schema.toFile());
                FileUtils.copyDirectory(fixture.resolve(SchemaConstants.SCHEMA_KEYSPACE_NAME).toFile(),
                                        schema.toFile());
                try (Stream<Path> tables = Files.list(fixture.resolve(SchemaConstants.SYSTEM_KEYSPACE_NAME)))
                {
                    String prefix = SystemKeyspace.BUILT_VIEWS + '-';
                    Path builtViews = tables.filter(table -> table.getFileName().toString().startsWith(prefix))
                                            .findFirst().get();
                    FileUtils.copyDirectory(builtViews.toFile(),
                                            data.resolve(SchemaConstants.SYSTEM_KEYSPACE_NAME)
                                                .resolve(builtViews.getFileName()).toFile());
                }
                node.config().set("materialized_views_enabled", true);
            }
            cluster.get(1).startup();
            cluster.get(2).startup();
            assertAgreement(cluster);
            for (IInvokableInstance node : new IInvokableInstance[]{ cluster.get(1), cluster.get(2) })
            {
                restart(node, "UPGRADING");
                assertAgreement(cluster);
            }
            for (IInvokableInstance node : new IInvokableInstance[]{ cluster.get(1), cluster.get(2) })
            {
                restart(node, "NONE");
                assertAgreement(cluster);
            }
        }
    }

    private static UUID assertAgreement(Cluster cluster)
    {
        Util.spinAssertEquals(true, () -> {
            UUID first = cluster.get(1).callOnInstance(() -> org.apache.cassandra.schema.Schema.instance.getVersion());
            UUID second = cluster.get(2).callOnInstance(() -> org.apache.cassandra.schema.Schema.instance.getVersion());
            return first.equals(second);
        }, 60);
        return cluster.get(1).callOnInstance(() -> org.apache.cassandra.schema.Schema.instance.getVersion());
    }

    /**
     * A node in DSE_6_8 killed with base writes in its commit log, whose views were truncated after the writes, replays
     * them at its next start in the mode with their view updates, to legacy views and views of DSE's format.
     */
    @Test
    public void testCommitLogReplay() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(AUTOCOMPACTION_ON_STARTUP_ENABLED, false);
             Cluster cluster = cluster(DseViewsNode.DSE_6_8_66, "DSE_6_8"))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            for (String base : new String[]{ "rlt", "rt1" })
                cluster.coordinator(1).execute("INSERT INTO v." + base + " (k, c, v, a, b) VALUES (1, 1, 2, 3, 4) " +
                                               "USING TIMESTAMP 10",
                                               ConsistencyLevel.ONE);
            waitForViewMutations(node);
            // the replay skips the commit log records of the views written before their truncation
            node.runOnInstance(() -> {
                for (ColumnFamilyStore cfs : Keyspace.open("v").getColumnFamilyStores())
                {
                    if (cfs.metadata().isView() && (cfs.name.startsWith("rlt_") || cfs.name.startsWith("rt1_")))
                        cfs.truncateBlocking();
                }
            });
            node.shutdown(false).get();
            node.startup();
            Map<String, Object[][]> expected = new LinkedHashMap<>();
            for (String base : new String[]{ "rlt", "rt1" })
            {
                expected.put("SELECT k, c, v, a, b FROM v." + base, new Object[][]{ row(1, 1, 2, 3, 4) });
                expected.put("SELECT v, k, c, a, b FROM v." + base + "_v", new Object[][]{ row(2, 1, 1, 3, 4) });
                expected.put("SELECT c, k FROM v." + base + "_keyonly", new Object[][]{ row(1, 1) });
            }
            expected.put("SELECT c, k, a FROM v.rlt_sub", new Object[][]{ row(1, 1, 3) });
            expected.put("SELECT k, c, a FROM v.rt1_sub", new Object[][]{ row(1, 1, 3) });
            expected.put("SELECT k, c, v, a FROM v.rt1_two", new Object[][]{ row(1, 1, 2, 3) });
            await().atMost(1, MINUTES)
                   .untilAsserted(() -> expected.forEach((query, rows) -> assertRows(node.executeInternal(query),
                                                                                     rows)));
        }
    }

    /**
     * A node in a DSE mode refuses to start, naming each, with views it can't maintain as DSE did.
     */
    @Test
    public void testStartRefusals() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(AUTOCOMPACTION_ON_STARTUP_ENABLED, false);
             Cluster cluster = cluster(DseViewsNode.DSE_6_8_66, "DSE_6_8"))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            // a view with a leftover row of a build in progress beside its built marker is built
            node.executeInternal("INSERT INTO system.view_builds_in_progress (keyspace_name, view_name, start_token, " +
                                 "end_token, last_token, keys_built) " +
                                 "VALUES ('v', 'lt_keyonly', '0', '10', '5', 1)");
            node.flush(SchemaConstants.SYSTEM_KEYSPACE_NAME);
            restart(node, "DSE_6_8");
            // a legacy view DSE creates and this release doesn't maintain
            node.executeInternal("UPDATE system_schema.views SET where_clause = 'k IS NOT NULL AND c IS NOT NULL " +
                                 "AND v IS NOT NULL AND a IS NOT NULL' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 'rlt_v'");
            node.executeInternal("UPDATE system_schema.columns SET kind = 'clustering', position = 2, " +
                                 "clustering_order = 'asc' " +
                                 "WHERE keyspace_name = 'v' AND table_name = 'rlt_v' AND column_name = 'a'");
            // views of both formats that filter with LIKE, which DSE takes with a SASI index, also nested
            node.executeInternal("UPDATE system_schema.views SET where_clause = 'k IS NOT NULL AND c IS NOT NULL " +
                                 "AND v IS NOT NULL AND v LIKE ''1%''' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 'lt_v'");
            node.executeInternal("UPDATE system_schema.views SET where_clause = 'k IS NOT NULL AND c IS NOT NULL " +
                                 "AND (v = ''0'' OR (v IS NOT NULL AND v LIKE ''1%''))' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 't1_v'");
            // views of both formats that filter with OR, which DSE evaluates as AND
            node.executeInternal("UPDATE system_schema.views " +
                                 "SET where_clause = '(k IS NOT NULL OR c IS NOT NULL) AND c IS NOT NULL' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 'rlt_keyonly'");
            node.executeInternal("UPDATE system_schema.views " +
                                 "SET where_clause = 'k IS NOT NULL AND (c IS NOT NULL OR v IS NOT NULL)' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 't1_keyonly'");
            // a view whose filter names a column a drop on DSE took from its base table
            node.executeInternal("UPDATE system_schema.views " +
                                 "SET where_clause = 'k IS NOT NULL AND c IS NOT NULL AND gone IS NOT NULL' " +
                                 "WHERE keyspace_name = 'v' AND view_name = 'rt1_sub'");
            // a view the node hasn't built
            node.executeInternal("DELETE FROM system.built_views " +
                                 "WHERE keyspace_name = 'v' AND view_name = 'rlt_sub'");
            node.flush(SchemaConstants.SCHEMA_KEYSPACE_NAME);
            node.flush(SchemaConstants.SYSTEM_KEYSPACE_NAME);
            node.shutdown().get();
            assertThatThrownBy(node::startup)
                                             .hasMessageContainingAll("storage_compatibility_mode DSE_6_8 refuses " +
                                                                      "starting with these materialized views: " +
                                                                      "this node can't maintain them",
                                                                      "materialized view v.rlt_v has more than one " +
                                                                      "regular base column in its primary key",
                                                                      "materialized view v.lt_v filters with LIKE",
                                                                      "materialized view v.t1_v filters with LIKE",
                                                                      "materialized view v.rlt_keyonly filters with OR",
                                                                      "materialized view v.t1_keyonly filters with OR",
                                                                      "materialized view v.rt1_sub filters on column " +
                                                                      "gone, which its base table doesn't have",
                                                                      "materialized view v.rlt_sub is not built on " +
                                                                      "this node");
            // the refused instance isn't shut down, and its leak detector would run later on keyspaces never
            // initialized
            node.runOnInstance(() -> {
                try
                {
                    Ref.shutdownReferenceReaper(1, MINUTES);
                }
                catch (Exception e)
                {
                    throw new RuntimeException(e);
                }
            });
        }
    }
}
