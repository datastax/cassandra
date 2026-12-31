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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.dsecompat.DseFixtures.DseViewsNode;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOCOMPACTION_ON_STARTUP_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.test.dsecompat.DseModeToUpgradingTestBase.restart;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.cells;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.cluster;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.dseRows;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.namedRows;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.rebuild;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.replay;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.viewRows;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.waitForViewMutations;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A node starts in storage_compatibility_mode DSE_6_8 or DSE_6_9 on the files of a DSE node with materialized views of
 * both formats, and maintains them as DSE did: the writes DSE made, made again on twin tables, give the view cells DSE
 * wrote, also through the view builder. The legacy views read as DSE read them, also in UPGRADING and NONE.
 */
@Category(SlowDseUpgradeTests.class)
public class DseModeViewsTest extends TestBaseImpl
{
    // the longest TTL of the writes
    private static final int TTL_SECONDS = 10;

    private static final String[] LEGACY_VIEWS = { "_v", "_sub", "_keyonly" };

    private static final String[] DSE_VIEWS = { "_v", "_keyonly", "_sub", "_filt", "_filt_sel", "_two", "_vf" };

    // the views DSE built over t1 after the writes, as t1_b<name>
    private static final String[] BUILT_VIEWS = { "_v", "_keyonly", "_filt", "_two" };

    @After
    public void clearTrieVersion()
    {
        // an instance in a DSE 6 mode sets it in the JVM it shares with the other instances
        TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
    }

    @Test
    public void testDseFormatViews68() throws Throwable
    {
        testDseFormatViews(DseViewsNode.DSE_6_8_66, "DSE_6_8");
    }

    @Test
    public void testDseFormatViews69() throws Throwable
    {
        testDseFormatViews(DseViewsNode.DSE_6_9_26, "DSE_6_9");
    }

    /**
     * The writes DSE made to the base of its views of DSE 6.7's format and of its legacy views give the same view cells
     * on twin tables, and the writes DSE failed are applied; the view builder gives the cells DSE's built for views
     * created after the writes. The views DSE wrote and the legacy twins read as DSE read the originals, also in
     * UPGRADING and NONE, where nodetool rebuild_view gives them the same rows and nodetool verify of every row of the
     * keyspace passes.
     */
    private static void testDseFormatViews(DseViewsNode dse, String mode) throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(AUTOCOMPACTION_ON_STARTUP_ENABLED, false);
             Cluster cluster = cluster(dse, mode))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            // DSE failed these: they move or delete a row of t1_two, which has v and a in its key, while a is null
            List<String> failedOnDse = Arrays.asList("UPDATE v.rt1 USING TIMESTAMP 5 SET v = 2 WHERE k = 10 AND c = 1;",
                                                     "DELETE v FROM v.rt1 USING TIMESTAMP 10 WHERE k = 12 AND c = 1;",
                                                     "DELETE FROM v.rt1 USING TIMESTAMP 20 WHERE k = 14 AND c = 1;",
                                                     "DELETE FROM v.rt1 USING TIMESTAMP 2 WHERE k = 6 AND c = 1;",
                                                     "UPDATE v.rt1 USING TIMESTAMP 2 SET v = 7 " +
                                                     "WHERE k = 15 AND c = 1;");
            replay(cluster, "rt1", failedOnDse);
            assertThat(cells(node, "rt1")).isEqualTo(cells(node, "t1"));
            replay(cluster, "rlt", Collections.emptyList());
            for (String view : LEGACY_VIEWS)
                assertThat(cells(node, "rlt" + view)).describedAs(view).isEqualTo(cells(node, "lt" + view));
            // DSE read the views once the TTLs of the writes had passed
            Thread.sleep(TimeUnit.SECONDS.toMillis(TTL_SECONDS));
            for (String view : DSE_VIEWS)
            {
                assertThat(cells(node, "rt1" + view)).describedAs(view).isEqualTo(cells(node, "t1" + view));
                assertThat(viewRows(cluster, "rt1" + view)).describedAs(view).isEqualTo(viewRows(cluster, "t1" + view));
            }
            Map<String, List<String>> dseRows = dseRows(dse);
            assertRowsAsDse(cluster, dseRows);

            for (String view : BUILT_VIEWS)
            {
                rebuild(node, "rt1" + view);
                assertThat(cells(node, "rt1" + view)).describedAs(view)
                                                     .isEqualTo(cells(node, "t1_b" + view.substring(1)));
            }

            // the writes DSE failed are applied, and the base rows with both v and a are the rows of t1_two
            for (String statement : failedOnDse)
                cluster.coordinator(1).execute(statement, ConsistencyLevel.ONE);
            waitForViewMutations(node);
            List<String> withBoth = new ArrayList<>();
            for (Object[] row : cluster.coordinator(1).execute("SELECT k, c, v, a FROM v.rt1", ConsistencyLevel.ONE))
            {
                if (row[2] != null && row[3] != null)
                    withBoth.add(Arrays.toString(row));
            }
            assertThat(viewRows(cluster, "rt1_two")).isEqualTo(withBoth);

            for (String next : new String[]{ "UPGRADING", "NONE" })
            {
                restart(node, next);
                assertRowsAsDse(cluster, dseRows);
            }

            // rebuild_view builds the views DSE wrote again from their base rows
            node.runOnInstance(() -> {
                for (String view : DSE_VIEWS)
                    Keyspace.open("v").getColumnFamilyStore("t1" + view).truncateBlocking();
            });
            node.nodetoolResult("rebuild_view", "v", "t1").asserts().success();
            await().atMost(1, MINUTES).untilAsserted(() -> assertRowsAsDse(cluster, dseRows));
            node.nodetoolResult("verify", "-f", "-e", "-v", "v").asserts().success();
        }
    }

    private static void assertRowsAsDse(Cluster cluster, Map<String, List<String>> dseRows)
    {
        for (String view : LEGACY_VIEWS)
            assertThat(namedRows(cluster, "rlt" + view)).describedAs(view).isEqualTo(dseRows.get("lt" + view));
        for (String view : DSE_VIEWS)
            assertThat(namedRows(cluster, "t1" + view)).describedAs(view).isEqualTo(dseRows.get("t1" + view));
    }
}
