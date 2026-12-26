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

package org.apache.cassandra.tools.dsepreflight;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseViewsNode;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.DseViewSchemaTest;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.service.DseViews;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The preflight inspection blocks on exactly the materialized views an upgraded node refuses to start with
 * ({@link DseViews}), with the same reason: both run on the schemas of the DSE nodes of the views fixtures, as DSE
 * wrote them and changed so that some views are refused.
 */
public class DseViewsPreflightTest
{
    @BeforeClass
    public static void setUp()
    {
        ServerTestUtils.daemonInitialization();
        // DSE's default partitioner, as in the sstables
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServer();
    }

    @Test
    public void testFixtures() throws Exception
    {
        for (DseViewsNode node : DseViewsNode.values())
        {
            DseViewSchemaTest.loadSchemaTables(node);
            boolean dse51 = node == DseViewsNode.FILTERED_DSE_5_1_51;
            Map<String, String> refused = refusedAtStart();
            assertThat(refused).describedAs(node.toString()).isEmpty();
            assertThat(preflight(dse51, new File(DseFixtures.viewsNodeDirectory(node))))
                .describedAs(node.toString()).isEqualTo(expectedFinding(refused));
        }
    }

    @Test
    public void testChangedSchema() throws Exception
    {
        // the preflight reads the schema tables this node flushes
        Assume.assumeTrue(DatabaseDescriptor.getSelectedSSTableFormat() instanceof BtiFormat);
        DseViewSchemaTest.loadSchemaTables(DseViewsNode.DSE_6_8_66);
        String hidden = "system_schema.hidden_columns WHERE keyspace_name = 'v' AND table_name = ";
        String views = "UPDATE system_schema.views SET where_clause = ";
        String view = " WHERE keyspace_name = 'v' AND view_name = ";
        // views of DSE's format with a hidden column missing, of another type, with another required flag, and a
        // selected column with another required flag
        executeInternal("DELETE FROM " + hidden + "'t1_v' AND column_name = '.v'");
        executeInternal("UPDATE " + hidden.replace(" WHERE", " SET type = 'text' WHERE") +
                        "'t1_filt' AND column_name = '.a'");
        executeInternal("UPDATE " + hidden.replace(" WHERE", " SET required_for_liveness = false WHERE") +
                        "'t1_two' AND column_name = '.v'");
        executeInternal("UPDATE system_schema.columns SET required_for_liveness = false " +
                        "WHERE keyspace_name = 'v' AND table_name = 't1_filt_sel' AND column_name = 'a'");
        // a legacy view with two regular base columns in its primary key
        executeInternal(views + "'k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a IS NOT NULL'" + view +
                        "'rlt_v'");
        executeInternal("UPDATE system_schema.columns SET kind = 'clustering', position = 2, " +
                        "clustering_order = 'asc' " +
                        "WHERE keyspace_name = 'v' AND table_name = 'rlt_v' AND column_name = 'a'");
        // filters with LIKE, with OR, and on a column the base table doesn't have
        executeInternal(views + "'k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND v LIKE ''1%'''" + view +
                        "'lt_v'");
        executeInternal(views + "'(k IS NOT NULL OR c IS NOT NULL) AND c IS NOT NULL'" + view + "'rlt_keyonly'");
        executeInternal(views + "'k IS NOT NULL AND c IS NOT NULL AND gone IS NOT NULL'" + view + "'rt1_sub'");
        Util.flush(Keyspace.open(SchemaConstants.SCHEMA_KEYSPACE_NAME));
        LifecycleTransaction.waitForDeletions();

        Map<String, String> refused = refusedAtStart();
        assertThat(refused.keySet()).containsExactly("v.lt_v", "v.rlt_keyonly", "v.rlt_v", "v.rt1_sub", "v.t1_filt",
                                                     "v.t1_filt_sel", "v.t1_two", "v.t1_v");
        assertThat(preflight(false, DatabaseDescriptor.getAllDataFileLocations())).isEqualTo(expectedFinding(refused));
    }

    /** The reason {@link DseViews} refuses each view of the schema tables, by {@code keyspace.view}, sorted. */
    private static Map<String, String> refusedAtStart()
    {
        Map<String, String> refused = new TreeMap<>();
        for (KeyspaceMetadata keyspace : SchemaKeyspace.fetchNonSystemKeyspaces())
        {
            for (ViewMetadata view : keyspace.views)
            {
                TableMetadata base = keyspace.tables.getNullable(view.baseTableName);
                assertThat(base).describedAs(view.toString()).isNotNull();
                String problem = DseViews.unsupported(base, view);
                if (problem != null)
                    refused.put(view.keyspace() + '.' + view.name(), "(base table " + view.keyspace() + '.' +
                                                                     view.baseTableName + ") " + problem);
            }
        }
        return refused;
    }

    private static String expectedFinding(Map<String, String> refused)
    {
        if (refused.isEmpty())
            return null;
        List<String> views = new ArrayList<>();
        refused.forEach((view, problem) -> views.add(view + ' ' + problem));
        return "materialized views HCD 2.0 does not maintain: " + String.join(", ", views);
    }

    /** The message of the preflight's MATERIALIZED_VIEW finding on the data directories, null without one. */
    private static String preflight(boolean dse51, File... dataDirectories)
    {
        List<Finding> findings = new ArrayList<>();
        SchemaInspector inspector = new SchemaInspector(dse51, List.of(dataDirectories), null,
                                                        Murmur3Partitioner.instance, false, Map.of(), 0, true,
                                                        findings);
        inspector.inspect();
        assertThat(inspector.schemaRead).isTrue();
        String message = null;
        for (Finding finding : findings)
        {
            if (finding.code.equals(SchemaInspector.MATERIALIZED_VIEW))
            {
                assertThat(message).isNull();
                message = finding.message;
            }
        }
        return message;
    }
}
