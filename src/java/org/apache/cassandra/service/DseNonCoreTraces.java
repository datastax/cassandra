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

package org.apache.cassandra.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence;
import org.apache.cassandra.nodes.DseNodeWorkloads;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;

import static org.apache.cassandra.net.DseCompatRefusals.Reason.NOT_SUPPORTED;

/**
 * Refuses the start of a node in a DSE compatibility mode on any trace of the DSE features this software does not
 * support: a workload other than Cassandra in this node's {@code nodes/local}, the keyspaces of DSE Graph, Analytics,
 * DSEFS, CFS and Advanced Replication, DSE Search indexes and {@code solr.data} directories, materialized views. It
 * runs once the schema is loaded and before the keyspaces are opened. In {@code DSE_5_1} the workload and the graphs
 * of DSE 5.1, kept elsewhere, are not checked yet.
 */
public final class DseNonCoreTraces
{
    /** The directory DSE Search keeps its index files in. */
    public static final String SOLR_DATA = "solr.data";
    /** The keyspaces of DSE Analytics, DSEFS, CFS and Advanced Replication; names are case-sensitive. */
    public static final Set<String> NON_CORE_KEYSPACES = Set.of("dse_analytics", "HiveMetaStore", "dsefs", "cfs",
                                                                "cfs_archive", "dse_advrep");
    private static final List<String> SEARCH_INDEX_PACKAGES = List.of("com.datastax.bdp.search.solr.",
                                                                      "com.datastax.bdp.cassandra.index.solr.");

    private DseNonCoreTraces()
    {
    }

    /**
     * Refuses the start in a DSE compatibility mode when a trace is found; a no-op otherwise.
     *
     * @throws StartupException listing the traces found
     */
    public static void verifyAtStartup() throws StartupException
    {
        if (!DatabaseDescriptor.getStorageCompatibilityMode().isDse())
            return;
        List<String> found = new ArrayList<>();
        DseNodeWorkloads local = Dse6UpgradeNodesPersistence.localWorkloadsInNodesDirectory();
        if (local != null)
            for (String trace : nonCore(local))
                found.add("this node's " + trace);
        String query = String.format("SELECT keyspace_name, graph_engine FROM %s.%s",
                                     SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.KEYSPACES);
        for (UntypedResultSet.Row row : QueryProcessor.executeInternal(query))
        {
            String keyspace = row.getString("keyspace_name");
            if (NON_CORE_KEYSPACES.contains(keyspace))
                found.add("keyspace " + keyspace);
            if (row.has("graph_engine"))
                found.add("graph keyspace " + keyspace);
        }
        for (String name : Schema.instance.getKeyspaces())
        {
            KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(name);
            if (keyspace == null)
                continue;
            for (TableMetadata table : keyspace.tables)
                for (IndexMetadata index : table.indexes)
                    if (index.isCustom() && index.options.containsKey(IndexTarget.CUSTOM_INDEX_OPTION_NAME) &&
                        isSearchIndexClass(index.getIndexClassName()))
                        found.add("search index " + table.keyspace + '.' + table.name + '.' + index.name);
            for (ViewMetadata view : keyspace.views)
                found.add("materialized view " + view.keyspace() + '.' + view.name());
        }
        for (File directory : DatabaseDescriptor.getAllDataFileLocations())
            if (new File(directory, SOLR_DATA).isDirectory())
                found.add("directory " + new File(directory, SOLR_DATA));
        if (!found.isEmpty())
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       DseCompatRefusals.refuse("starting with DSE features", NOT_SUPPORTED, found));
    }

    /** What a DSE node record holds beyond the Cassandra workload; empty for a Cassandra or {@code Unknown} one. */
    public static List<String> nonCore(DseNodeWorkloads node)
    {
        List<String> found = new ArrayList<>(3);
        for (String workload : node.workloads)
        {
            if (isNonCore(workload))
            {
                found.add("workloads " + node.workloads);
                break;
            }
        }
        if (Boolean.TRUE.equals(node.graph))
            found.add("graph true");
        if (node.workload != null && isNonCore(node.workload))
            found.add("workload " + node.workload);
        return found;
    }

    private static boolean isNonCore(String workload)
    {
        return !DseNodeWorkloads.CASSANDRA.equals(workload) && !"Unknown".equals(workload);
    }

    /** Whether {@code className} is one of DSE Search's index classes. */
    public static boolean isSearchIndexClass(String className)
    {
        if (className == null)
            return false;
        for (String prefix : SEARCH_INDEX_PACKAGES)
            if (className.startsWith(prefix))
                return true;
        return false;
    }
}
