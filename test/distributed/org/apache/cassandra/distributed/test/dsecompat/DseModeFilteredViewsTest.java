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
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.After;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseViewsNode;

import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOCOMPACTION_ON_STARTUP_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.test.dsecompat.DseModeToUpgradingTestBase.restart;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.cells;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.cluster;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.dseRows;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.namedRows;
import static org.apache.cassandra.distributed.test.dsecompat.DseViewsFixture.replay;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node starts in storage_compatibility_mode DSE_6_8, DSE_6_9 or DSE_5_1 on the files of a DSE node with legacy views
 * that filter on columns outside their primary key, reads them as DSE did, and writes moving rows out of and into the
 * filters give DSE's rows, also in UPGRADING and NONE.
 */
@Category(SlowDseUpgradeTests.class)
public class DseModeFilteredViewsTest extends TestBaseImpl
{
    // the legacy views of f and rf in the fixture views-filtered
    private static final String[] FILTERED_VIEWS = { "_a", "_av", "_sel", "_v1", "_b", "_s" };

    // the keys whose writes in that fixture move a row out of a view's filter, into it, or both
    private static final List<Integer> MEMBERSHIP_KEYS = List.of(2, 3, 5, 6, 7, 9, 18, 20, 23, 24);

    private static final Pattern WRITE_KEY = Pattern.compile("(WHERE k = |VALUES \\()(\\d+)");

    private static final Pattern ROW_KEY = Pattern.compile("(^|, )k=(\\d+)");

    @After
    public void clearTrieVersion()
    {
        // an instance in a DSE 6 mode sets it in the JVM it shares with the other instances
        TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
    }

    @Test
    public void testFilteredLegacyViews68() throws Throwable
    {
        testFilteredLegacyViews(DseViewsNode.FILTERED_DSE_6_8_66, "DSE_6_8");
    }

    @Test
    public void testFilteredLegacyViews69() throws Throwable
    {
        testFilteredLegacyViews(DseViewsNode.FILTERED_DSE_6_9_26, "DSE_6_9");
    }

    @Test
    public void testFilteredLegacyViews51() throws Throwable
    {
        testFilteredLegacyViews(DseViewsNode.FILTERED_DSE_5_1_51, "DSE_5_1");
    }

    /**
     * A node in a DSE mode starts on the files of a DSE node with legacy views that filter on columns outside
     * their primary key and reads them as DSE did, and the writes DSE made give the view cells DSE wrote on twin
     * tables. The writes that move rows out of a view's filter and into it give the rows DSE gave, also in UPGRADING
     * and NONE.
     */
    private static void testFilteredLegacyViews(DseViewsNode dse, String mode) throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(AUTOCOMPACTION_ON_STARTUP_ENABLED, false);
             Cluster cluster = cluster(dse, mode))
        {
            IInvokableInstance node = cluster.get(1);
            node.startup();
            Map<String, List<String>> dseRows = dseRows(dse);
            for (String view : FILTERED_VIEWS)
                assertThat(namedRows(cluster, "f" + view)).describedAs(view).isEqualTo(dseRows.get("f" + view));
            replay(cluster, DseFixtures.filteredViewsWrites("rf"));
            for (String view : FILTERED_VIEWS)
                assertThat(cells(node, "rf" + view)).describedAs(view).isEqualTo(cells(node, "f" + view));

            List<String> membership = new ArrayList<>();
            for (String statement : DseFixtures.filteredViewsWrites("rf"))
            {
                if (MEMBERSHIP_KEYS.contains(writeKey(statement)))
                    membership.add(statement);
            }
            int offset = 0;
            for (String phase : new String[]{ mode, "UPGRADING", "NONE" })
            {
                if (!phase.equals(mode))
                    restart(node, phase);
                offset += 100;
                List<String> moved = new ArrayList<>();
                for (String statement : membership)
                    moved.add(withWriteKey(statement, writeKey(statement) + offset));
                replay(cluster, moved);
                for (String view : FILTERED_VIEWS)
                    assertThat(rowsOfKeys(namedRows(cluster, "rf" + view), MEMBERSHIP_KEYS, offset)).describedAs(phase + ' ' + view)
                                                                                                    .containsExactlyInAnyOrderElementsOf(rowsOfKeys(dseRows.get("f" + view), MEMBERSHIP_KEYS, 0));
            }
        }
    }

    private static int writeKey(String statement)
    {
        Matcher matcher = WRITE_KEY.matcher(statement);
        return matcher.find() ? Integer.parseInt(matcher.group(2)) : -1;
    }

    private static String withWriteKey(String statement, int key)
    {
        return WRITE_KEY.matcher(statement).replaceFirst("$1" + key);
    }

    /**
     * The rows of {@code rows} of a key of {@code keys} plus {@code offset}, with that key.
     */
    private static List<String> rowsOfKeys(List<String> rows, List<Integer> keys, int offset)
    {
        List<String> selected = new ArrayList<>();
        for (String row : rows)
        {
            Matcher matcher = ROW_KEY.matcher(row);
            if (matcher.find() && keys.contains(Integer.parseInt(matcher.group(2)) - offset))
                selected.add(matcher.replaceFirst("$1k=" + (Integer.parseInt(matcher.group(2)) - offset)));
        }
        return selected;
    }
}
