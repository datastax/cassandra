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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.net.DseCompat;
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
 * runs once the schema is loaded and before the keyspaces are opened. In {@code DSE_5_1} also the keyspaces of DSE
 * 5.1's Analytics and Search and the keyspaces of a DSE 5.1 graph; the workloads of DSE 5.1 nodes are checked by the
 * preflight only.
 */
public final class DseNonCoreTraces
{
    /** The directory DSE Search keeps its index files in. */
    public static final String SOLR_DATA = "solr.data";
    /** The keyspaces of DSE Analytics, DSEFS, CFS and Advanced Replication; names are case-sensitive. */
    public static final Set<String> NON_CORE_KEYSPACES = Set.of("dse_analytics", "HiveMetaStore", "dsefs", "cfs",
                                                                "cfs_archive", "dse_advrep");
    /** The keyspaces of DSE 5.1's Analytics and Search: DSE 6 core creates {@code solr_admin} on every node. */
    public static final Set<String> DSE51_NON_CORE_KEYSPACES = Set.of("spark_system", "solr_admin");
    /** The suffix of the system keyspace of a DSE graph, which holds the {@code shared_data} table of a Classic one. */
    public static final String CLASSIC_GRAPH_SYSTEM_SUFFIX = "_system";
    /** A table of the system keyspace of a DSE Classic graph. */
    public static final String CLASSIC_GRAPH_SHARED_DATA = "shared_data";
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
        String query = String.format("SELECT keyspace_name, graph_engine, replication FROM %s.%s",
                                     SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.KEYSPACES);
        boolean dse51 = DseCompat.isDse51();
        UntypedResultSet rows = QueryProcessor.executeInternal(query);
        Map<String, String> replicationClasses = new HashMap<>();
        for (UntypedResultSet.Row row : rows)
            replicationClasses.put(row.getString("keyspace_name"), row.getFrozenTextMap("replication").get("class"));
        for (UntypedResultSet.Row row : rows)
        {
            String keyspace = row.getString("keyspace_name");
            if (NON_CORE_KEYSPACES.contains(keyspace) || dse51 && DSE51_NON_CORE_KEYSPACES.contains(keyspace))
                found.add("keyspace " + keyspace);
            // DSE 5.1 has no graph_engine: a graph is the keyspaces <graph>, <graph>_system and <graph>_pvt, the last
            // of LocalStrategy, which no CQL statement creates; a DSE 6 Classic graph may have none either: it is the
            // keyspaces <graph> and <graph>_system, the last holding the graph's shared_data table
            if (row.has("graph_engine") ||
                dse51 && replicationClasses.containsKey(keyspace + "_system") &&
                isLocalStrategy(replicationClasses.get(keyspace + "_pvt")) ||
                !dse51 && hasClassicGraphSystemKeyspace(keyspace))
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

    /** Whether {@code <keyspace>_system} has the {@code shared_data} table of a DSE Classic graph. */
    private static boolean hasClassicGraphSystemKeyspace(String keyspace)
    {
        KeyspaceMetadata system = Schema.instance.getKeyspaceMetadata(keyspace + CLASSIC_GRAPH_SYSTEM_SUFFIX);
        return system != null && system.tables.getNullable(CLASSIC_GRAPH_SHARED_DATA) != null;
    }

    private static boolean isLocalStrategy(String replicationClass)
    {
        return LocalStrategy.class.getName().equals(replicationClass) ||
               LocalStrategy.class.getSimpleName().equals(replicationClass);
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
