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

package org.apache.cassandra.repair.purge;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExternalResource;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.ViewAbstractTest;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.Schema;

import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.OPTION;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.compaction;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.flagOn;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

/**
 * The option is not supported on materialized views, whatever its value and whatever the node-level flag.
 */
public class RepairCoveredPurgeViewTest extends ViewAbstractTest
{
    // the flag allows the option on tables, but not on views
    @Rule
    public final ExternalResource flag = flagOn();

    @Test
    public void optionRejectedOnCreateView()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");

        for (boolean option : new boolean[]{ true, false })
        {
            String view = createViewName();
            String query = String.format("CREATE MATERIALIZED VIEW %s.%s AS SELECT * FROM %s.%s " +
                                         "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)",
                                         KEYSPACE, view, KEYSPACE, currentTable()) +
                           " WITH " + compaction(option);

            assertThatThrownBy(() -> QueryProcessor.executeOnceInternal(query))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("not supported on materialized views");
            assertNull(Schema.instance.getView(KEYSPACE, view));
        }
    }

    @Test
    public void optionRejectedOnAlterView()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");
        String alter = String.format("ALTER MATERIALIZED VIEW %s.%s", KEYSPACE, view);

        for (boolean option : new boolean[]{ true, false })
        {
            assertThatThrownBy(() -> QueryProcessor.executeOnceInternal(alter + " WITH " + compaction("LeveledCompactionStrategy", option)))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessageContaining("not supported on materialized views");
            assertFalse(Schema.instance.getView(KEYSPACE, view).metadata.params.compaction.options().containsKey(OPTION));
        }

        // without the key the compaction params can still be changed
        QueryProcessor.executeOnceInternal(alter + " WITH compaction = {'class': 'LeveledCompactionStrategy'}");
        assertEquals("LeveledCompactionStrategy", Schema.instance.getView(KEYSPACE, view).metadata.params.compaction.klass().getSimpleName());
    }
}
