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

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Modifier;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import javax.annotation.Nullable;

import org.antlr.runtime.RecognitionException;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.schema.CQLTypeParser;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.Dse51ColumnTypes;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.schema.Types;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.service.DseAccessControlCheck;
import org.apache.cassandra.service.DseNonCoreTraces;
import org.apache.cassandra.service.DseViews;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.tools.dsepreflight.Finding.blocking;
import static org.apache.cassandra.tools.dsepreflight.Finding.info;
import static org.apache.cassandra.tools.dsepreflight.Finding.warning;
import static org.apache.cassandra.tools.dsepreflight.NodeInspector.list;

/**
 * The checks of the preflight inspection on DSE's schema ({@code system_schema}) and on its access controls
 * ({@code system_auth.role_permissions}), both read offline from the sstables of this node ({@link DseTableReader}).
 * The schema rows are turned into this software's metadata with the parsers of its own schema load (table parameters by
 * {@link SchemaKeyspace#createTableParamsFromRow}, types by {@link CQLTypeParser}, replication by
 * {@link KeyspaceParams#create}), so that what an upgraded node would fail to load is found here first. Most rules on
 * DSE features are those the startup checks of the DSE modes refuse ({@link DseNonCoreTraces},
 * {@link DseAccessControlCheck}); a DSE 5.1 node's are read from big sstables, its local keyspaces left out.
 */
final class SchemaInspector
{
    private static final String SCHEMA = SchemaConstants.SCHEMA_KEYSPACE_NAME;
    /** DSE 6.8's tables of the schema of DSE Graph (Core engine) keyspaces, absent without graph keyspaces. */
    private static final List<String> GRAPH_SCHEMA_TABLES = List.of("vertices", "edges");
    /** The DSE class of tiered storage, the only one of its hierarchy that a table names. */
    static final String TIERED_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.TieredCompactionStrategy";
    private static final String PROXY_PERMISSION_PREFIX = "PROXY.";
    private static final String NETWORK_TOPOLOGY_STRATEGY = "NetworkTopologyStrategy";
    private static final String SIMPLE_STRATEGY = "SimpleStrategy";
    private static final String EVERYWHERE_STRATEGY = "EverywhereStrategy";
    /** DSE core's own replicated keyspaces, which only DSE uses. */
    private static final Set<String> DSE_KEYSPACES = Set.of("dse_security", "dse_leases", "dse_perf", "dse_system",
                                                            "dse_insights", "dse_audit",
                                                            "solr_admin", "system_backups");
    /** The code of the finding on the materialized views HCD 2.0 does not maintain ({@link #checkViews}). */
    static final String MATERIALIZED_VIEW = "MATERIALIZED_VIEW";
    /** The code of the finding on the materialized views not built on this node ({@link #checkViews}). */
    static final String VIEW_BUILD = "VIEW_BUILD";
    /** The code of the finding on the columns of a type DSE 5.1 does not read ({@link #checkColumnTypes}). */
    static final String COLUMN_TYPE = "COLUMN_TYPE";
    /** The code of the finding on the tables with vector columns ({@link #checkVectorColumns}). */
    static final String VECTOR_COLUMN = "VECTOR_COLUMN";
    /** The option of a vector SAI index that names its similarity function. */
    private static final String SIMILARITY_FUNCTION_OPTION = "similarity_function";
    /** The suffix of the private keyspace of a DSE 5.1 graph, on {@code LocalStrategy}. */
    private static final String DSE51_GRAPH_PRIVATE_SUFFIX = "_pvt";

    /** whether the node runs DSE 5.1: big sstables, its local keyspaces left out */
    private final boolean dse51;

    private final List<File> dataDirectories;
    /** the DSEFS keyspace named in {@code dse.yaml}, when it is not DSE's default */
    @Nullable
    private final String dsefsKeyspace;
    /** the partitioner of the cluster, which every table of the schema has */
    private final IPartitioner partitioner;
    /** whether dse.yaml enables system_info_encryption, whose own finding covers its tables */
    private final boolean systemInfoEncryption;
    /** the nodes of each data center, this node included, as nodes/local and nodes/peers record them */
    private final Map<String, Integer> nodesByDataCenter;
    /** the nodes without a data center in nodes/local and nodes/peers, not in {@link #nodesByDataCenter} */
    private final int nodesWithoutDataCenter;
    /** whether nodes/local and nodes/peers could both be read, so that every node is counted */
    private final boolean nodesFilesRead;
    private final List<Finding> findings;

    private final Map<String, UntypedResultSet.Row> keyspaces = new TreeMap<>();
    private final Map<String, Map<String, UntypedResultSet.Row>> tables = new TreeMap<>();
    private final Map<String, Map<String, UntypedResultSet.Row>> views = new TreeMap<>();
    private final Map<String, Map<String, List<UntypedResultSet.Row>>> columns = new HashMap<>();
    /** the hidden columns of the views of DSE 6.7's format, by keyspace and view */
    private final Map<String, Map<String, List<UntypedResultSet.Row>>> hiddenColumns = new HashMap<>();
    private final Map<String, List<UntypedResultSet.Row>> types = new HashMap<>();
    private final List<UntypedResultSet.Row> indexes = new ArrayList<>();
    private final List<UntypedResultSet.Row> functions = new ArrayList<>();
    private final List<UntypedResultSet.Row> triggers = new ArrayList<>();
    private final List<UntypedResultSet.Row> droppedColumns = new ArrayList<>();
    private final Set<String> graphSchemaKeyspaces = new TreeSet<>();
    private final Map<String, TableMetadata> built = new HashMap<>();

    /** whether the schema could be read; the summary depends on it */
    boolean schemaRead;
    int keyspaceCount;
    int tableCount;
    int viewCount;

    SchemaInspector(boolean dse51, List<File> dataDirectories, @Nullable String dsefsKeyspace, IPartitioner partitioner,
                    boolean systemInfoEncryption,
                    Map<String, Integer> nodesByDataCenter, int nodesWithoutDataCenter, boolean nodesFilesRead,
                    List<Finding> findings)
    {
        this.dse51 = dse51;
        this.dataDirectories = dataDirectories;
        this.dsefsKeyspace = dsefsKeyspace;
        this.partitioner = partitioner;
        this.systemInfoEncryption = systemInfoEncryption;
        this.nodesByDataCenter = nodesByDataCenter;
        this.nodesWithoutDataCenter = nodesWithoutDataCenter;
        this.nodesFilesRead = nodesFilesRead;
        this.findings = findings;
    }

    void inspect()
    {
        schemaRead = readSchema();
        if (schemaRead)
        {
            if (dse51)
                checkViewTableRows();
            checkKeyspaces();
            Map<String, Types> typesByKeyspace = checkTypes();
            checkTables(typesByKeyspace);
            if (dse51)
                checkColumnTypes();
            checkIndexes();
            checkViews(typesByKeyspace);
            if (!dse51)
                checkVectorColumns();
            checkDroppedColumns();
            checkFunctions();
            checkTriggers();
            checkAuthReplication();
        }
    }

    /** The keyspaces of the schema, sorted. */
    List<String> keyspaceNames()
    {
        return new ArrayList<>(keyspaces.keySet());
    }

    // ---- reading ----

    private boolean readSchema()
    {
        List<String> unreadable = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        DseTableReader.TableRows keyspaceRows = read(SchemaKeyspaceTables.KEYSPACES, List.of("keyspace_name"),
                                                     List.of(), unreadable, missing, true);
        DseTableReader.TableRows tableRows = read(SchemaKeyspaceTables.TABLES, List.of("keyspace_name"),
                                                  List.of("table_name"), unreadable, missing, true);
        DseTableReader.TableRows columnRows = read(SchemaKeyspaceTables.COLUMNS, List.of("keyspace_name"),
                                                   List.of("table_name", "column_name"), unreadable, missing, true);
        DseTableReader.TableRows viewRows = read(SchemaKeyspaceTables.VIEWS, List.of("keyspace_name"),
                                                 List.of("view_name"), unreadable, missing, false);
        DseTableReader.TableRows hiddenColumnRows = read(SchemaKeyspaceTables.HIDDEN_COLUMNS, List.of("keyspace_name"),
                                                         List.of("table_name", "column_name"), unreadable, missing,
                                                         false);
        DseTableReader.TableRows typeRows = read(SchemaKeyspaceTables.TYPES, List.of("keyspace_name"),
                                                 List.of("type_name"), unreadable, missing, false);
        DseTableReader.TableRows indexRows = read(SchemaKeyspaceTables.INDEXES, List.of("keyspace_name"),
                                                  List.of("table_name", "index_name"), unreadable, missing, false);
        DseTableReader.TableRows functionRows = read(SchemaKeyspaceTables.FUNCTIONS, List.of("keyspace_name"),
                                                     List.of("function_name", "argument_types"), unreadable, missing,
                                                     false);
        DseTableReader.TableRows triggerRows = read(SchemaKeyspaceTables.TRIGGERS, List.of("keyspace_name"),
                                                    List.of("table_name", "trigger_name"), unreadable, missing, false);
        DseTableReader.TableRows droppedRows = read(SchemaKeyspaceTables.DROPPED_COLUMNS, List.of("keyspace_name"),
                                                    List.of("table_name", "column_name"), unreadable, missing, false);
        List<DseTableReader.TableRows> graphRows = new ArrayList<>();
        if (!dse51) // DSE 5.1 has no such tables
            for (String graphTable : GRAPH_SCHEMA_TABLES)
                graphRows.add(read(graphTable, List.of("keyspace_name"), List.of(), unreadable, missing, false));

        if (!missing.isEmpty())
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "no data directory holds " + list(missing) + " (data directories " + dataDirectories +
                                          ')'));
        if (!unreadable.isEmpty())
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "cannot read " + list(unreadable)));
        if (keyspaceRows == null || tableRows == null || columnRows == null)
            return false;
        if (keyspaceRows.rows.isEmpty())
        {
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "system_schema.keyspaces holds no row in " + dataDirectories + " (sstables " +
                                          keyspaceRows.sstables + ')'));
            return false;
        }

        for (UntypedResultSet.Row row : schemaRows(keyspaceRows))
            keyspaces.put(row.getString("keyspace_name"), row);
        for (UntypedResultSet.Row row : schemaRows(tableRows))
            tables.computeIfAbsent(row.getString("keyspace_name"),
                                   k -> new TreeMap<>()).put(row.getString("table_name"), row);
        for (UntypedResultSet.Row row : schemaRows(columnRows))
            columns.computeIfAbsent(row.getString("keyspace_name"),
                                    k -> new HashMap<>()).computeIfAbsent(row.getString("table_name"),
                                                                          k -> new ArrayList<>()).add(row);
        for (UntypedResultSet.Row row : schemaRows(hiddenColumnRows))
            hiddenColumns.computeIfAbsent(row.getString("keyspace_name"),
                                          k -> new HashMap<>()).computeIfAbsent(row.getString("table_name"),
                                                                                k -> new ArrayList<>()).add(row);
        for (UntypedResultSet.Row row : schemaRows(viewRows))
            views.computeIfAbsent(row.getString("keyspace_name"),
                                  k -> new TreeMap<>()).put(row.getString("view_name"), row);
        for (UntypedResultSet.Row row : schemaRows(typeRows))
            types.computeIfAbsent(row.getString("keyspace_name"), k -> new ArrayList<>()).add(row);
        indexes.addAll(schemaRows(indexRows));
        functions.addAll(schemaRows(functionRows));
        triggers.addAll(schemaRows(triggerRows));
        droppedColumns.addAll(schemaRows(droppedRows));
        for (DseTableReader.TableRows rows : graphRows)
            if (rows != null)
                for (UntypedResultSet.Row row : rows.rows)
                    graphSchemaKeyspaces.add(row.getString("keyspace_name"));
        keyspaceCount = keyspaces.size();
        for (Map<String, UntypedResultSet.Row> keyspaceTables : tables.values())
            tableCount += keyspaceTables.size();
        for (Map<String, UntypedResultSet.Row> keyspaceViews : views.values())
            viewCount += keyspaceViews.size();
        return true;
    }

    /**
     * The rows read; none when not read. DSE 5.1 lists {@code system} and {@code system_schema} too, which HCD 2.0
     * defines itself: left out.
     */
    private List<UntypedResultSet.Row> schemaRows(@Nullable DseTableReader.TableRows rows)
    {
        if (rows == null)
            return List.of();
        if (!dse51)
            return rows.rows;
        List<UntypedResultSet.Row> kept = new ArrayList<>(rows.rows.size());
        for (UntypedResultSet.Row row : rows.rows)
            if (!SchemaConstants.LOCAL_SYSTEM_KEYSPACE_NAMES.contains(row.getString("keyspace_name")))
                kept.add(row);
        return kept;
    }

    /** Reads a table of {@code system_schema}; null when it cannot be read, or when it is required and absent. */
    @Nullable
    private DseTableReader.TableRows read(String table, List<String> partitionKey, List<String> clustering,
                                          List<String> unreadable, List<String> missing, boolean required)
    {
        try
        {
            DseTableReader.TableRows rows = readTable(SCHEMA, table, partitionKey, clustering);
            if (required && !rows.found)
            {
                missing.add(SCHEMA + '.' + table);
                return null;
            }
            return rows;
        }
        catch (Exception e)
        {
            unreadable.add(SCHEMA + '.' + table + " (" + e + ')');
            return null;
        }
        catch (AssertionError | FSError e)
        {
            // a damaged big sstable can fail its reader so
            if (!dse51)
                throw e;
            unreadable.add(SCHEMA + '.' + table + " (" + e + ')');
            return null;
        }
    }

    private DseTableReader.TableRows readTable(String keyspace, String table, List<String> partitionKey,
                                               List<String> clustering) throws IOException
    {
        return dse51 ? DseTableReader.readBig(dataDirectories, keyspace, table, partitionKey, clustering)
                     : DseTableReader.read(dataDirectories, keyspace, table, partitionKey, clustering);
    }

    // ---- keyspaces ----

    private void checkKeyspaces()
    {
        Map<String, List<String>> nonCore = new TreeMap<>();
        List<String> graph = new ArrayList<>();
        List<String> unloadable = new ArrayList<>();
        for (Map.Entry<String, UntypedResultSet.Row> entry : keyspaces.entrySet())
        {
            String name = entry.getKey();
            UntypedResultSet.Row row = entry.getValue();
            String feature = nonCoreKeyspaceFeature(name);
            if (feature == null && name.equals(dsefsKeyspace))
                feature = nonCoreKeyspaceFeature("dsefs");
            if (feature == null && dse51 && DseNonCoreTraces.DSE51_NON_CORE_KEYSPACES.contains(name))
                feature = "DSE Analytics and Search";
            if (feature != null)
                nonCore.computeIfAbsent(feature, f -> new ArrayList<>()).add(name);
            if (row.has("graph_engine"))
                graph.add(name + " (graph_engine " + safe(row.getString("graph_engine")) + ')');
            else if (dse51 && keyspaces.containsKey(name + "_system") &&
                     keyspaces.containsKey(name + DSE51_GRAPH_PRIVATE_SUFFIX) &&
                     isLocalStrategy(keyspaces.get(name + DSE51_GRAPH_PRIVATE_SUFFIX)))
                graph.add(name + " (with " + name + "_system and " + name + DSE51_GRAPH_PRIVATE_SUFFIX + ')');
            else if (dse51 && name.endsWith(DSE51_GRAPH_PRIVATE_SUFFIX) && isLocalStrategy(row))
                graph.add(name + " (LocalStrategy)");
            try
            {
                KeyspaceParams.create(!row.has("durable_writes") || row.getBoolean("durable_writes"),
                                      row.has("replication") ? row.getFrozenTextMap("replication") : Map.of());
            }
            catch (RuntimeException e)
            {
                unloadable.add(name + ": " + message(e));
            }
        }
        for (Map.Entry<String, List<String>> entry : nonCore.entrySet())
            findings.add(blocking("NON_CORE_KEYSPACE",
                                  entry.getKey() + " keyspaces: " + list(entry.getValue())));
        Set<String> graphTraces = new TreeSet<>(graph);
        for (String keyspace : graphSchemaKeyspaces)
            if (!keyspaces.containsKey(keyspace) || !keyspaces.get(keyspace).has("graph_engine"))
                graphTraces.add(keyspace + " (rows in system_schema.vertices or system_schema.edges)");
        if (!graphTraces.isEmpty())
            findings.add(blocking("GRAPH_KEYSPACE",
                                  "DSE Graph keyspaces: " + list(graphTraces)));
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_KEYSPACE",
                                  "keyspaces whose replication HCD 2.0 cannot load: " + list(unloadable)));
    }

    /** Whether the keyspace of {@code row} is on {@code LocalStrategy}, as DSE 5.1's Graph creates its private one. */
    private static boolean isLocalStrategy(UntypedResultSet.Row row)
    {
        try
        {
            String className = row.has("replication") ? row.getFrozenTextMap("replication").get("class") : null;
            return LocalStrategy.class.getName().equals(className) || "LocalStrategy".equals(className);
        }
        catch (RuntimeException e)
        {
            return false; // UNLOADABLE_KEYSPACE
        }
    }

    /**
     * Blocks unless each data center of the nodes files can meet the {@code LOCAL_QUORUM} of {@code system_auth}, the
     * default {@code auth_read_consistency_level} (checked when every node's data center is known).
     */
    private void checkAuthReplication()
    {
        UntypedResultSet.Row row = keyspaces.get(SchemaConstants.AUTH_KEYSPACE_NAME);
        if (row == null)
        {
            findings.add(blocking("SYSTEM_AUTH_REPLICATION",
                                  "the schema read from this node's sstables has no system_auth keyspace"));
            return;
        }
        Map<String, String> replication;
        try
        {
            replication = row.has("replication") ? row.getFrozenTextMap("replication") : Map.of();
        }
        catch (RuntimeException e)
        {
            return; // UNLOADABLE_KEYSPACE reports it
        }
        List<String> problems = replicationProblems(replication);
        if (!problems.isEmpty())
            findings.add(blocking("SYSTEM_AUTH_REPLICATION",
                                  "the replication of system_auth is " + cql(replication) + ": " +
                                  String.join("; ", problems)));
    }

    /** What stops {@code LOCAL_QUORUM} in a data center of the nodes, every node up. */
    private List<String> replicationProblems(Map<String, String> replication)
    {
        List<String> problems = new ArrayList<>();
        String className = shortClassName(replication.getOrDefault("class", ""));
        Map<String, Integer> replicasByDataCenter = new TreeMap<>();
        if (SIMPLE_STRATEGY.equals(className))
        {
            String factorValue = replication.get("replication_factor");
            Integer factor = factorValue == null ? null : replicas(factorValue);
            if (factor == null || factor == 0)
                problems.add("its replication_factor is " + (factorValue == null ? "missing" : quoted(factorValue)));
            else if (nodesByDataCenter.size() > 1)
                problems.add("SimpleStrategy does not place replicas in each of the data centers " +
                             list(nodesByDataCenter.keySet()));
            else
                for (String dataCenter : nodesByDataCenter.keySet())
                    replicasByDataCenter.put(dataCenter, factor);
        }
        else if (NETWORK_TOPOLOGY_STRATEGY.equals(className))
        {
            for (String dataCenter : nodesByDataCenter.keySet())
            {
                String listed = replication.get(dataCenter);
                Integer replicas = listed == null ? null : replicas(listed);
                if (replicas == null || replicas == 0)
                    problems.add(dataCenter + " has no replica");
                else
                    replicasByDataCenter.put(dataCenter, replicas);
            }
            if (nodesByDataCenter.isEmpty() && !anyReplica(replication))
                problems.add("it lists no data center with a replica");
        }
        else if (EVERYWHERE_STRATEGY.equals(className))
        {
            // LOCAL_QUORUM counts the replicas of the whole ring, which only a data center of most of the nodes holds
            if (nodesByDataCenter.size() > 1)
                problems.add("EverywhereStrategy over the data centers " + list(nodesByDataCenter.keySet()));
        }
        else
        {
            problems.add(replication.containsKey("class") ? "its class " + className + " is not supported"
                                                          : "it has no replication class");
        }
        if (countsExact())
        {
            for (Map.Entry<String, Integer> entry : replicasByDataCenter.entrySet())
            {
                int nodes = nodesByDataCenter.get(entry.getKey());
                if (entry.getValue() / 2 + 1 > nodes)
                    problems.add(entry.getKey() + " has " + entry.getValue() + " replicas and " + nodes +
                                 " node(s), fewer than its LOCAL_QUORUM");
            }
        }
        return problems;
    }

    /** Whether the nodes of each data center are all counted: the data center of every node known, from files read. */
    private boolean countsExact()
    {
        return nodesFilesRead && nodesWithoutDataCenter == 0 && !nodesByDataCenter.isEmpty();
    }

    /** A CQL string literal: {@code value} in single quotes, its quotes doubled. */
    private static String quoted(String value)
    {
        return '\'' + value.replace("'", "''") + '\'';
    }

    /** The class name of a replication strategy without the package of this software's strategies. */
    private static String shortClassName(String className)
    {
        String prefix = NodeInspector.LOCATOR_PACKAGE;
        return className.startsWith(prefix) ? className.substring(prefix.length()) : className;
    }

    private static boolean anyReplica(Map<String, String> replication)
    {
        for (Map.Entry<String, String> option : replication.entrySet())
        {
            Integer replicas = replicas(option.getValue());
            if (!option.getKey().equals("class") && replicas != null && replicas > 0)
                return true;
        }
        return false;
    }

    /** The replicas of a replication option; null when it is no number, or a negative one. */
    @Nullable
    private static Integer replicas(String value)
    {
        try
        {
            int replicas = Integer.parseInt(value.trim());
            return replicas < 0 ? null : replicas;
        }
        catch (NumberFormatException e)
        {
            return null;
        }
    }

    /** A replication map as cqlsh shows it, the class without the package of this software's strategies. */
    private static String cql(Map<String, String> replication)
    {
        if (replication.isEmpty())
            return "not known";
        List<String> options = new ArrayList<>();
        if (replication.containsKey("class"))
            options.add("'class': " + quoted(shortClassName(replication.get("class"))));
        for (Map.Entry<String, String> option : new TreeMap<>(replication).entrySet())
        {
            if (!option.getKey().equals("class"))
                options.add(quoted(option.getKey()) + ": " + quoted(option.getValue()));
        }
        return '{' + String.join(", ", options) + '}';
    }

    // ---- types and tables ----

    private Map<String, Types> checkTypes()
    {
        Map<String, Types> result = new HashMap<>();
        List<String> unloadable = new ArrayList<>();
        for (Map.Entry<String, List<UntypedResultSet.Row>> entry : types.entrySet())
        {
            Types.RawBuilder builder = Types.rawBuilder(entry.getKey());
            try
            {
                for (UntypedResultSet.Row row : entry.getValue())
                    builder.add(row.getString("type_name"),
                                row.has("field_names") ? row.getFrozenList("field_names",
                                                                           UTF8Type.instance) : List.of(),
                                row.has("field_types") ? row.getFrozenList("field_types",
                                                                           UTF8Type.instance) : List.of());
                result.put(entry.getKey(), builder.build());
            }
            catch (RuntimeException e)
            {
                unloadable.add(entry.getKey() + ": " + message(e));
            }
        }
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_TYPE",
                                  "user types HCD 2.0 cannot load: " + list(unloadable)));
        return result;
    }

    private void checkTables(Map<String, Types> typesByKeyspace)
    {
        List<String> tiered = new ArrayList<>();
        List<String> encrypted = new ArrayList<>();
        List<String> systemInfoEncrypted = new ArrayList<>();
        List<String> unloadableClasses = new ArrayList<>();
        List<String> unloadableTables = new ArrayList<>();
        List<String> compact = new ArrayList<>();
        List<String> legacyAuth = new ArrayList<>();
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : tables.entrySet())
        {
            for (Map.Entry<String, UntypedResultSet.Row> entry : keyspace.getValue().entrySet())
            {
                String name = keyspace.getKey() + '.' + entry.getKey();
                UntypedResultSet.Row row = entry.getValue();
                if (SchemaConstants.AUTH_KEYSPACE_NAME.equals(keyspace.getKey()) &&
                    SchemaConstants.LEGACY_AUTH_TABLES.contains(entry.getKey()))
                    legacyAuth.add(name);
                Set<TableMetadata.Flag> flags = Collections.emptySet();
                try
                {
                    Set<String> flagNames = row.has("flags") ? row.getFrozenSet("flags", UTF8Type.instance) : Set.of();
                    flags = TableMetadata.Flag.fromStringSet(flagNames);
                    if (!TableMetadata.Flag.isCQLTable(flags))
                        compact.add(name + " (flags " + new TreeSet<>(TableMetadata.Flag.toStringSet(flags)) + ')');
                }
                catch (RuntimeException e)
                {
                    unloadableTables.add(name + ": flags " + message(e));
                }
                List<String> encryptedList = NodeInspector.SYSTEM_INFO_ENCRYPTED_TABLES.contains(name) ? systemInfoEncrypted
                                                                                              : encrypted;
                TableParams params = checkTableParams(keyspace.getKey(), entry.getKey(), row, tiered, encryptedList,
                                                      unloadableClasses, unloadableTables);
                TableMetadata metadata = build(keyspace.getKey(), entry.getKey(), row, flags, params, typesByKeyspace,
                                               unloadableTables);
                if (metadata != null)
                    built.put(name, metadata);
            }
        }
        // a view has its own options
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : views.entrySet())
        {
            if (SchemaConstants.isSystemKeyspace(keyspace.getKey()))
                continue;
            for (Map.Entry<String, UntypedResultSet.Row> entry : keyspace.getValue().entrySet())
                checkTableParams(keyspace.getKey(), entry.getKey(), entry.getValue(), tiered, encrypted,
                                 unloadableClasses, unloadableTables);
        }
        if (!tiered.isEmpty())
            findings.add(blocking("TIERED_STORAGE",
                                  "tables using DSE tiered storage: " + list(tiered)));
        if (!encrypted.isEmpty())
            findings.add(blocking("TDE_TABLE",
                                  "encrypted (TDE) tables: " + list(encrypted)));
        // with the setting on, its own TDE_TABLE finding blocks
        if (!systemInfoEncrypted.isEmpty() && !systemInfoEncryption)
            findings.add(blocking("TDE_TABLE",
                                  "tables system_info_encryption encrypted, still with an encrypting compression: " +
                                          list(systemInfoEncrypted)));
        if (!unloadableClasses.isEmpty())
            findings.add(blocking("UNLOADABLE_CLASS",
                                  "tables with a compaction or compression class HCD 2.0 cannot load: " +
                                          list(unloadableClasses)));
        if (!unloadableTables.isEmpty())
            findings.add(blocking("UNLOADABLE_TABLE",
                                  "tables HCD 2.0 cannot load: " + list(unloadableTables)));
        if (!compact.isEmpty())
            findings.add(blocking("COMPACT_STORAGE",
                                  "tables with COMPACT STORAGE: " + list(compact)));
        if (!legacyAuth.isEmpty())
            findings.add(blocking("LEGACY_AUTH_TABLES",
                                  "legacy authentication tables: " + list(legacyAuth)));
    }

    /** DSE 5.1: blocks on the columns of a type HCD 2.0 does not write for DSE 5.1, which refuse an upgraded start. */
    private void checkColumnTypes()
    {
        List<String> found = new ArrayList<>();
        for (Map.Entry<String, TableMetadata> table : new TreeMap<>(built).entrySet())
        {
            for (ColumnMetadata column : table.getValue().columns())
            {
                String unreadable = Dse51ColumnTypes.unreadable(column.type);
                if (unreadable != null)
                    found.add(table.getKey() + '.' + safe(column.name.toString()) + " (" + safe(unreadable) + ')');
            }
        }
        if (!found.isEmpty())
            findings.add(blocking(COLUMN_TYPE, "columns of a type DSE 5.1 does not read: " + list(found)));
    }

    /**
     * The parameters of a table row, as the schema load of an upgraded node reads them; the compaction and
     * compression classes are checked first, so that the finding names them. Null when they cannot be loaded.
     */
    @Nullable
    private TableParams checkTableParams(String keyspaceName, String tableName, UntypedResultSet.Row row,
                                         List<String> tiered, List<String> encrypted, List<String> unloadableClasses,
                                         List<String> unloadableTables)
    {
        String name = keyspaceName + '.' + tableName;
        boolean classesLoad = true;
        Map<String, String> compaction = row.has("compaction") ? row.getFrozenTextMap("compaction") : Map.of();
        Map<String, String> compression = row.has("compression") ? row.getFrozenTextMap("compression") : Map.of();
        String compactionClass = compaction.get("class");
        String compressionClass = compression.containsKey("class") ? compression.get("class")
                                                                   : compression.get("sstable_compression");
        if (compressionClass != null && NodeInspector.isEncryptingCompressor(compressionClass))
        {
            encrypted.add(name + " (compression class " + safe(compressionClass) + ')');
            classesLoad = false;
        }
        else if (!compression.isEmpty())
        {
            try
            {
                CompressionParams.fromStoredMap(compression, keyspaceName, tableName);
            }
            catch (RuntimeException e)
            {
                unloadableClasses.add(name + ": compression " + safe(compression.toString()) + " (" + message(e) + ')');
                classesLoad = false;
            }
        }
        if (compactionClass != null &&
            (compactionClass.equals(TIERED_COMPACTION_STRATEGY) || compactionClass.equals("TieredCompactionStrategy")))
        {
            tiered.add(name + " (compaction class " + safe(compactionClass) + ')');
            classesLoad = false;
        }
        else if (!compaction.isEmpty())
        {
            try
            {
                CompactionParams.fromMap(compaction);
            }
            catch (RuntimeException e)
            {
                unloadableClasses.add(name + ": compaction class " + safe(compactionClass) + " (" + message(e) + ')');
                classesLoad = false;
            }
        }
        if (!classesLoad)
            return null;
        try
        {
            return SchemaKeyspace.createTableParamsFromRow(row, keyspaceName, tableName);
        }
        catch (RuntimeException e)
        {
            unloadableTables.add(name + ": table options (" + message(e) + ')');
            return null;
        }
    }

    /** The metadata of a table, as the schema load builds it; null, with the reason recorded, when not built. */
    @Nullable
    private TableMetadata build(String keyspace, String table, UntypedResultSet.Row row, Set<TableMetadata.Flag> flags,
                                @Nullable TableParams params,
                                Map<String, Types> typesByKeyspace, List<String> unloadable)
    {
        List<UntypedResultSet.Row> columnRows = columns.getOrDefault(keyspace, Map.of()).getOrDefault(table, List.of());
        if (columnRows.isEmpty())
        {
            unloadable.add(keyspace + '.' + table + ": no column in system_schema.columns");
            return null;
        }
        try
        {
            Types keyspaceTypes = typesByKeyspace.getOrDefault(keyspace, Types.none());
            TableMetadata.Builder builder = TableMetadata.builder(keyspace, table, TableId.fromUUID(row.getUUID("id")))
                                                         .partitioner(partitioner);
            builder.flags(flags);
            if (params != null)
                builder.params(params);
            for (UntypedResultSet.Row column : columnRows)
                builder.addColumn(column(column, keyspaceTypes));
            return builder.build();
        }
        catch (RuntimeException | AssertionError e)
        {
            unloadable.add(keyspace + '.' + table + ": " + message(e));
            return null;
        }
    }

    /** A column of {@code system_schema.columns}, as the schema load reads it. */
    private static ColumnMetadata column(UntypedResultSet.Row row, Types types)
    {
        String keyspace = row.getString("keyspace_name");
        String table = row.getString("table_name");
        ColumnMetadata.Kind kind = ColumnMetadata.Kind.valueOf(row.getString("kind").toUpperCase());
        ColumnMetadata.ClusteringOrder order =
            ColumnMetadata.ClusteringOrder.valueOf(row.getString("clustering_order").toUpperCase());
        AbstractType<?> type = CQLTypeParser.parse(keyspace, row.getString("type"), types);
        if (order == ColumnMetadata.ClusteringOrder.DESC)
            type = ReversedType.getInstance(type);
        ColumnIdentifier name = new ColumnIdentifier(row.getBytes("column_name_bytes"), row.getString("column_name"));
        ColumnMetadata column = new ColumnMetadata(keyspace, table, name, type, row.getInt("position"), kind, null);
        boolean requiredForLiveness = row.has("required_for_liveness") && row.getBoolean("required_for_liveness");
        return requiredForLiveness ? column.withViewFlags(false, true) : column;
    }

    // ---- indexes ----

    private void checkIndexes()
    {
        List<String> search = new ArrayList<>();
        List<String> unloadable = new ArrayList<>();
        for (UntypedResultSet.Row row : indexes)
        {
            String name = row.getString("keyspace_name") + '.' + row.getString("table_name") + '.' +
                    row.getString("index_name");
            String kind = row.has("kind") ? row.getString("kind") : null;
            if (!IndexMetadata.Kind.CUSTOM.name().equals(kind))
                continue;
            Map<String, String> options = row.has("options") ? row.getFrozenTextMap("options") : Map.of();
            String className = options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME);
            if (className == null)
            {
                unloadable.add(name + " (no " + IndexTarget.CUSTOM_INDEX_OPTION_NAME + " option)");
                continue;
            }
            String expanded = IndexMetadata.expandAliases(className);
            if (DseNonCoreTraces.isSearchIndexClass(expanded))
            {
                search.add(name + " (" + safe(expanded) + ')');
                continue;
            }
            String problem = indexClassProblem(expanded);
            if (problem != null)
                unloadable.add(name + " (" + safe(expanded) + problem + ')');
        }
        if (!search.isEmpty())
            findings.add(blocking("SEARCH_INDEX",
                                  "DSE Search indexes: " + list(search)));
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_CLASS",
                                  "indexes of a class HCD 2.0 cannot load: " + list(unloadable)));
    }

    /**
     * Null when {@code SecondaryIndexManager} builds an index of the class, "" when it does not find it (a no-op index
     * with {@code cassandra.index.unknown_custom_class.ignore}), else why it refuses it; the class is not initialised.
     */
    @Nullable
    private static String indexClassProblem(String className)
    {
        String unusable = " is not an index class HCD 2.0 can load";
        Class<?> type;
        try
        {
            type = Class.forName(className, false, FBUtilities.class.getClassLoader());
        }
        catch (ClassNotFoundException | NoClassDefFoundError e)
        {
            return "";
        }
        catch (LinkageError e)
        {
            return unusable;
        }
        if (!Index.class.isAssignableFrom(type) || type.isInterface() || Modifier.isAbstract(type.getModifiers()))
            return unusable;
        try
        {
            // the manager, in another package, calls the constructor by reflection
            MethodHandles.publicLookup().accessClass(type);
            type.getConstructor(ColumnFamilyStore.class, IndexMetadata.class);
            return null;
        }
        catch (IllegalAccessException | NoSuchMethodException | LinkageError | SecurityException e)
        {
            return unusable;
        }
    }

    // ---- views ----

    /**
     * Blocks on the materialized views an upgraded node does not maintain as DSE did and refuses to start with
     * ({@link DseViews#unsupported(TableMetadata, ViewMetadata)}), and on those it fails to load: a filter that cannot
     * be read, a format version HCD 2.0 does not know, a missing base table or columns, columns or a base table that
     * cannot be loaded; and on the views without the built marker of this node in {@code system.built_views}, which an
     * upgraded node also refuses to start with. The options of a view are checked with the tables'
     * ({@link #checkTables}).
     */
    private void checkViews(Map<String, Types> typesByKeyspace)
    {
        // read on the first view it is needed for
        Set<String> builtViews = null;
        boolean builtViewsRead = false;
        List<String> unsupported = new ArrayList<>();
        List<String> unbuilt = new ArrayList<>();
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : views.entrySet())
        {
            if (SchemaConstants.isSystemKeyspace(keyspace.getKey()))
                continue;
            for (Map.Entry<String, UntypedResultSet.Row> entry : keyspace.getValue().entrySet())
            {
                String keyspaceName = safe(keyspace.getKey());
                UntypedResultSet.Row row = entry.getValue();
                String baseTable = row.has("base_table_name") ? safe(row.getString("base_table_name")) : null;
                String trace = viewTrace(keyspaceName, safe(entry.getKey()), baseTable);
                String problem = viewProblem(keyspace.getKey(), entry.getKey(), row, typesByKeyspace);
                if (problem != null)
                {
                    unsupported.add(trace + ' ' + problem);
                    continue;
                }
                if (!builtViewsRead)
                {
                    builtViews = readBuiltViews();
                    builtViewsRead = true;
                }
                if (builtViews != null && !builtViews.contains(keyspace.getKey() + '.' + entry.getKey()))
                    unbuilt.add(trace);
            }
        }
        if (!unsupported.isEmpty())
            findings.add(blocking(MATERIALIZED_VIEW,
                                  "materialized views HCD 2.0 does not maintain: " + list(unsupported)));
        if (!unbuilt.isEmpty())
            findings.add(blocking(VIEW_BUILD,
                                  "materialized views not built on this node: " + list(unbuilt)));
    }

    /** Why an upgraded node refuses to start with a view, or null if it starts with it. */
    @Nullable
    private String viewProblem(String keyspace, String view, UntypedResultSet.Row row,
                               Map<String, Types> typesByKeyspace)
    {
        int version = row.has("version") ? row.getInt("version") : 0;
        if (version != 0 && version != 1)
            return "has the format version " + version + ", which HCD 2.0 does not know";
        UUID baseId = row.has("base_table_id") ? row.getUUID("base_table_id") : null;
        String baseName = row.has("base_table_name") ? row.getString("base_table_name") : null;
        UntypedResultSet.Row base = baseName == null ? null : tables.getOrDefault(keyspace, Map.of()).get(baseName);
        if (base == null || baseId == null || !base.has("id") || !baseId.equals(base.getUUID("id")))
            return "has no base table of id " + baseId;
        if (columns.getOrDefault(keyspace, Map.of()).getOrDefault(view, List.of()).isEmpty())
            return "has no column in system_schema.columns";
        WhereClause whereClause;
        try
        {
            whereClause = WhereClause.parse(row.has("where_clause") ? row.getString("where_clause") : "");
        }
        catch (RecognitionException | RuntimeException e)
        {
            return "has a filter HCD 2.0 cannot read (" + message(e) + ')';
        }
        TableMetadata baseMetadata = built.get(keyspace + '.' + baseName);
        if (baseMetadata == null)
            return "has a base table HCD 2.0 cannot load";
        ViewMetadata metadata;
        try
        {
            metadata = viewMetadata(keyspace, view, row, whereClause, ViewMetadata.Version.values()[version],
                                    typesByKeyspace.getOrDefault(keyspace, Types.none()));
        }
        catch (RuntimeException | AssertionError e)
        {
            return "has columns HCD 2.0 cannot load (" + message(e) + ')';
        }
        return DseViews.unsupported(baseMetadata, metadata);
    }

    /**
     * The metadata of a view, with its hidden columns, as the schema load builds it from the rows of
     * {@code system_schema.views}, {@code columns} and {@code hidden_columns}.
     */
    private ViewMetadata viewMetadata(String keyspace, String view, UntypedResultSet.Row row, WhereClause whereClause,
                                      ViewMetadata.Version version, Types types)
    {
        TableMetadata.Builder builder = TableMetadata.builder(keyspace, view, TableId.fromUUID(row.getUUID("id")))
                                                     .kind(TableMetadata.Kind.VIEW)
                                                     .partitioner(partitioner);
        for (UntypedResultSet.Row column : columns.get(keyspace).get(view))
            builder.addColumn(column(column, types));
        for (UntypedResultSet.Row column : hiddenColumns.getOrDefault(keyspace, Map.of()).getOrDefault(view, List.of()))
        {
            ColumnMetadata hidden = column(column, types);
            if (hidden.kind != ColumnMetadata.Kind.REGULAR)
                throw new IllegalArgumentException("hidden column " + hidden.name + " is not a regular column");
            builder.addColumn(hidden.withViewFlags(true, hidden.isRequiredForLiveness()));
        }
        boolean includeAll = row.has("include_all_columns") && row.getBoolean("include_all_columns");
        return new ViewMetadata(TableId.fromUUID(row.getUUID("base_table_id")), row.getString("base_table_name"),
                                includeAll, whereClause, builder.build(), version);
    }

    /**
     * The views {@code system.built_views} of this node marks built, as {@code keyspace.view}; null when it cannot be
     * read, which its own finding reports.
     */
    @Nullable
    private Set<String> readBuiltViews()
    {
        try
        {
            DseTableReader.TableRows rows = readTable(SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.BUILT_VIEWS,
                                                      List.of("keyspace_name"), List.of("view_name"));
            Set<String> built = new TreeSet<>();
            for (UntypedResultSet.Row row : rows.rows)
                built.add(row.getString("keyspace_name") + '.' + row.getString("view_name"));
            return built;
        }
        catch (Exception | AssertionError | FSError e)
        {
            findings.add(blocking(VIEW_BUILD,
                                  "cannot read system." + SystemKeyspace.BUILT_VIEWS + " (" + message(e) + ')'));
            return null;
        }
    }

    /**
     * DSE 5.1: blocks on a row of {@code system_schema.tables} with the name or id of a materialized view, which a
     * failed {@code UNRESTRICT ROWS} on the view leaves and no node starts with; a row with the name is no table.
     */
    private void checkViewTableRows()
    {
        List<String> found = new ArrayList<>();
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : views.entrySet())
        {
            Map<String, UntypedResultSet.Row> keyspaceTables = tables.getOrDefault(keyspace.getKey(), Map.of());
            for (Map.Entry<String, UntypedResultSet.Row> view : keyspace.getValue().entrySet())
            {
                UUID viewId = view.getValue().has("id") ? view.getValue().getUUID("id") : null;
                for (Map.Entry<String, UntypedResultSet.Row> entry : keyspaceTables.entrySet())
                    if (entry.getKey().equals(view.getKey()) ||
                        viewId != null && entry.getValue().has("id") && viewId.equals(entry.getValue().getUUID("id")))
                        found.add(qualified(keyspace.getKey(), entry.getKey()) + " (view " +
                                  qualified(keyspace.getKey(), view.getKey()) + ')');
                // a row with the view's id only is still checked as a table
                if (keyspaceTables.containsKey(view.getKey()))
                {
                    keyspaceTables.remove(view.getKey());
                    tableCount--;
                }
            }
        }
        if (!found.isEmpty())
            findings.add(blocking("VIEW_TABLE_ROW", "rows of system_schema.tables of a materialized view: " +
                                                    list(found)));
    }

    // ---- vector columns ----

    /**
     * Blocks on each user table with a vector at any depth of a column type; warns on dropped vector columns only.
     * DSE 6.9 stores the type in its CQL form, {@code vector<float, 3>}, which {@link CQLTypeParser} reads.
     */
    private void checkVectorColumns()
    {
        Map<String, List<String>> droppedByTable = new TreeMap<>();
        for (UntypedResultSet.Row row : droppedColumns)
        {
            String keyspace = row.getString("keyspace_name");
            String type = row.has("type") ? row.getString("type") : null;
            if (type == null || leftOutOfVectorCheck(keyspace))
                continue;
            try
            {
                if (!holdsVector(CQLTypeParser.parseDroppedType(keyspace, type)))
                    continue;
            }
            catch (RuntimeException e)
            {
                // a dropped type HCD 2.0 cannot parse is UNLOADABLE_TABLE's
                continue;
            }
            droppedByTable.computeIfAbsent(keyspace + '.' + row.getString("table_name"), k -> new ArrayList<>())
                          .add(safe(row.getString("column_name")) + " (" + safe(type) + ')');
        }
        droppedByTable.values().forEach(dropped -> dropped.sort(null));

        Set<String> blocked = new TreeSet<>();
        for (Map.Entry<String, TableMetadata> entry : new TreeMap<>(built).entrySet())
        {
            TableMetadata table = entry.getValue();
            if (leftOutOfVectorCheck(table.keyspace))
                continue;
            Set<String> vectorColumns = new TreeSet<>();
            List<String> shown = new ArrayList<>();
            List<UntypedResultSet.Row> columnRows = new ArrayList<>(columns.getOrDefault(table.keyspace, Map.of())
                                                                           .getOrDefault(table.name, List.of()));
            columnRows.sort(Comparator.comparing(row -> row.getString("column_name")));
            for (UntypedResultSet.Row row : columnRows)
            {
                String name = row.getString("column_name");
                ColumnMetadata column = table.getColumn(new ColumnIdentifier(name, true));
                if (column == null || !holdsVector(column.type))
                    continue;
                vectorColumns.add(name);
                shown.add(safe(name) + " (" + safe(row.getString("type")) + ')');
            }
            if (vectorColumns.isEmpty())
                continue;
            String them = vectorColumns.size() == 1 ? "it" : "them";
            List<String> indexesOnThem = new ArrayList<>();
            List<String> unparsedTargets = new ArrayList<>();
            for (UntypedResultSet.Row row : indexes)
            {
                if (!table.keyspace.equals(row.getString("keyspace_name")) ||
                    !table.name.equals(row.getString("table_name")))
                    continue;
                Map<String, String> options = row.has("options") ? row.getFrozenTextMap("options") : Map.of();
                String target = options.get(IndexTarget.TARGET_OPTION_NAME);
                String index = table.keyspace + '.' + table.name + '.' + safe(row.getString("index_name"));
                Pair<ColumnMetadata, IndexTarget.Type> parsed;
                try
                {
                    parsed = target == null ? null : TargetParser.parse(table, target);
                }
                catch (RuntimeException e)
                {
                    parsed = null;
                }
                if (parsed == null)
                {
                    // an upgraded node would fail to create that index too; named, as it may be on a vector column
                    unparsedTargets.add(index + " (target " + safe(target) + ')');
                    continue;
                }
                if (!vectorColumns.contains(parsed.left.name.toString()))
                    continue;
                String className = options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME);
                String similarity = options.get(SIMILARITY_FUNCTION_OPTION);
                indexesOnThem.add(index + " (" +
                                  (className != null ? safe(className)
                                                     : "kind " + (row.has("kind") ? row.getString("kind")
                                                                                  : "unknown")) +
                                  (similarity == null ? "" : ", " + SIMILARITY_FUNCTION_OPTION + ' ' +
                                   safe(similarity)) +
                                  ')');
            }
            String name = table.keyspace + '.' + table.name;
            List<String> dropped = droppedByTable.getOrDefault(name, List.of());
            blocked.add(name);
            findings.add(blocking(VECTOR_COLUMN,
                                  "the table " + name + " has the vector column" +
                                  (vectorColumns.size() == 1 ? " " : "s ") + String.join(", ", shown) +
                                  (indexesOnThem.isEmpty() ? "" : "; the indexes on " + them + ": " +
                                   String.join(", ", indexesOnThem)) +
                                  (dropped.isEmpty() ? "" : "; its dropped vector column" +
                                                            (dropped.size() == 1 ? ": " : "s: ") +
                                                            String.join(", ", dropped)) +
                                  (unparsedTargets.isEmpty() ? "" : "; its indexes whose target does not parse: " +
                                                                    String.join(", ", unparsedTargets))));
        }
        droppedByTable.forEach((name, dropped) -> {
            if (!blocked.contains(name))
                findings.add(warning(VECTOR_COLUMN,
                                     "the table " + name + " has the dropped vector column" +
                                     (dropped.size() == 1 ? " " : "s ") + String.join(", ", dropped)));
        });
    }

    /** Whether the vector check leaves the tables of {@code keyspace} out: the system keyspaces and DSE core's own. */
    private static boolean leftOutOfVectorCheck(String keyspace)
    {
        return SchemaConstants.isSystemKeyspace(keyspace) || DSE_KEYSPACES.contains(keyspace);
    }

    /** Whether {@code type} is a vector or holds one at any depth. */
    private static boolean holdsVector(AbstractType<?> type)
    {
        if (type.isVector())
            return true;
        for (AbstractType<?> subType : type.subTypes)
            if (holdsVector(subType))
                return true;
        return false;
    }

    // ---- dropped columns ----

    /** The types of the dropped columns, which the schema load of an upgraded node parses as well. */
    private void checkDroppedColumns()
    {
        List<String> unloadable = new ArrayList<>();
        for (UntypedResultSet.Row row : droppedColumns)
        {
            String keyspace = row.getString("keyspace_name");
            String name = keyspace + '.' + row.getString("table_name") + '.' + safe(row.getString("column_name"));
            try
            {
                CQLTypeParser.parseDroppedType(keyspace, row.has("type") ? row.getString("type") : null);
            }
            catch (RuntimeException e)
            {
                unloadable.add(name + " (type " + (row.has("type") ? row.getString("type") : null) + ": " + message(e) +
                               ')');
            }
        }
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_TABLE",
                                  "dropped columns of a type HCD 2.0 cannot load: " + list(unloadable)));
    }

    // ---- functions and triggers ----

    private void checkFunctions()
    {
        List<String> javascript = new ArrayList<>();
        List<String> other = new ArrayList<>();
        for (UntypedResultSet.Row row : functions)
        {
            String language = row.has("language") ? row.getString("language") : null;
            if (language == null || "java".equalsIgnoreCase(language))
                continue;
            List<String> arguments = row.has("argument_types") ? row.getFrozenList("argument_types",
                                                                                   UTF8Type.instance) : List.of();
            String name = row.getString("keyspace_name") + '.' + safe(row.getString("function_name")) + '(' +
                    safe(String.join(", ", arguments)) + ')';
            if ("javascript".equalsIgnoreCase(language))
                javascript.add(name);
            else
                other.add(name + " (language " + safe(language) + ')');
        }
        if (!javascript.isEmpty())
            findings.add(blocking("JAVASCRIPT_UDF",
                                  "user-defined functions written in JavaScript: " + list(javascript)));
        if (!other.isEmpty())
            findings.add(blocking("UDF_LANGUAGE",
                                  "user-defined functions in a language HCD 2.0 does not run: " + list(other)));
    }

    private void checkTriggers()
    {
        List<String> found = new ArrayList<>();
        for (UntypedResultSet.Row row : triggers)
        {
            Map<String, String> options = row.has("options") ? row.getFrozenTextMap("options") : Map.of();
            found.add(row.getString("keyspace_name") + '.' + row.getString("table_name") + '.' +
                      safe(row.getString("trigger_name")) + " (class " +
                      safe(options.get("class")) + ')');
        }
        if (!found.isEmpty())
            findings.add(warning("TRIGGER",
                                 "triggers: " + list(found)));
    }

    // ---- access controls ----

    void checkAccessControls()
    {
        checkRowLevelTables();
        DseTableReader.TableRows rows;
        try
        {
            rows = readTable(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS, List.of("role"),
                             List.of("resource"));
        }
        catch (Exception e)
        {
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "cannot read system_auth." + AuthKeyspace.ROLE_PERMISSIONS + " (" + e + ')'));
            return;
        }
        catch (AssertionError | FSError e)
        {
            if (!dse51)
                throw e;
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "cannot read system_auth." + AuthKeyspace.ROLE_PERMISSIONS + " (" + e + ')'));
            return;
        }
        if (!rows.found)
            findings.add(warning("NO_ROLE_PERMISSIONS",
                                 "no data directory holds system_auth." + AuthKeyspace.ROLE_PERMISSIONS));
        else if (rows.sstables.isEmpty())
            findings.add(info("NO_ROLE_PERMISSIONS",
                              "system_auth." + AuthKeyspace.ROLE_PERMISSIONS + " has no sstable on this node"));
        List<String> restrictions = new ArrayList<>();
        List<String> rowGrants = new ArrayList<>();
        List<String> proxy = new ArrayList<>();
        List<String> delegations = new ArrayList<>();
        List<String> lone = new ArrayList<>();
        List<String> unknownPermissions = new ArrayList<>();
        List<String> unknownResources = new ArrayList<>();
        for (UntypedResultSet.Row row : rows.rows)
        {
            String role = row.getString("role");
            String resource = row.getString("resource");
            Set<String> permissions = setOrEmpty(row, "permissions");
            Set<String> restricted = setOrEmpty(row, DseAccessControlCheck.RESTRICTED_COLUMN);
            if (!restricted.isEmpty())
                restrictions.add(permissionsEntry(role, resource, restricted));
            Set<String> grantables = setOrEmpty(row, DseAccessControlCheck.GRANTABLES_COLUMN);
            if (!grantables.isEmpty())
                delegations.add(permissionsEntry(role, resource, grantables));
            if (resource.startsWith(DseAccessControlCheck.ROWS_RESOURCE_PREFIX))
            {
                // as the startup check reads them: a row of a rows/ resource with no permissions grants nothing
                if (!permissions.isEmpty())
                    rowGrants.add(permissionsEntry(role, resource, permissions));
                continue;
            }
            if (permissions.isEmpty())
                continue;
            Set<String> proxyNames = new TreeSet<>();
            for (String permission : permissions)
                if (permission.startsWith(PROXY_PERMISSION_PREFIX))
                    proxyNames.add(permission);
            if (!proxyNames.isEmpty())
                proxy.add(permissionsEntry(role, resource, proxyNames));
            if (!CassandraAuthorizer.isKnownResourceName(resource))
            {
                unknownResources.add(permissionsEntry(role, resource, permissions));
                continue;
            }
            String loneName = CassandraAuthorizer.dseLoneWriteGrantName(resource, permissions);
            if (loneName != null)
                lone.add(permissionsEntry(role, resource, Set.of(loneName)));
            List<String> unknown = CassandraAuthorizer.unknownPermissionNames(resource, permissions);
            unknown.removeAll(proxyNames);
            if (!unknown.isEmpty())
                unknownPermissions.add(permissionsEntry(role, resource, new TreeSet<>(unknown)));
        }
        for (List<String> entries : List.of(restrictions, rowGrants, proxy, delegations, lone, unknownPermissions,
                                            unknownResources))
            Collections.sort(entries);
        if (!restrictions.isEmpty())
            findings.add(blocking("RESTRICT",
                                  "DSE RESTRICT entries in system_auth.role_permissions: " + list(restrictions)));
        if (!rowGrants.isEmpty())
            findings.add(blocking("ROW_LEVEL_ACCESS",
                                  "DSE row-level access control grants in system_auth.role_permissions: " +
                                  list(rowGrants)));
        // DSE grants every permission of a role to the role that creates it, PROXY.LOGIN and PROXY.EXECUTE included, so
        // these rows exist on most clusters whether or not an application logs in by proxy: a warning, not a refusal
        if (!proxy.isEmpty())
            findings.add(warning("PROXY_GRANT",
                                 "DSE proxy authentication grants: " + list(proxy)));
        if (!delegations.isEmpty())
            findings.add(warning("DELEGATION",
                                 "DSE AUTHORIZE FOR delegations (grantables): " + list(delegations)));
        if (!lone.isEmpty())
            findings.add(warning("LONE_WRITE_GRANT",
                                 "DSE UPDATE or TRUNCATE granted alone: " + list(lone)));
        if (!unknownPermissions.isEmpty())
            findings.add(warning("DSE_ONLY_PERMISSION",
                                 "DSE permissions HCD 2.0 does not have: " + list(unknownPermissions)));
        if (!unknownResources.isEmpty())
            findings.add(warning("DSE_ONLY_RESOURCE",
                                 "grants on DSE resources HCD 2.0 does not have: " + list(unknownResources)));
        if (!rows.rows.isEmpty())
            findings.add(info("AUTH_REPLICA",
                              "system_auth.role_permissions read from this node's replica: " + rows.rows.size() +
                                      " rows"));
    }

    private void checkRowLevelTables()
    {
        List<String> restricted = new ArrayList<>();
        List<String> otherExtensions = new ArrayList<>();
        List<Map.Entry<String, Map<String, UntypedResultSet.Row>>> tablesAndViews = new ArrayList<>(tables.entrySet());
        tablesAndViews.addAll(views.entrySet());
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : tablesAndViews)
        {
            for (Map.Entry<String, UntypedResultSet.Row> entry : keyspace.getValue().entrySet())
            {
                UntypedResultSet.Row row = entry.getValue();
                if (!row.has("extensions"))
                    continue;
                Map<String, ByteBuffer> extensions = row.getFrozenMap("extensions", UTF8Type.instance,
                                                                      BytesType.instance);
                String name = keyspace.getKey() + '.' + entry.getKey();
                if (extensions.containsKey(DseAccessControlCheck.RLAC_EXTENSION_KEY))
                    restricted.add(name);
                Set<String> others = new TreeSet<>(extensions.keySet());
                others.remove(DseAccessControlCheck.RLAC_EXTENSION_KEY);
                if (!others.isEmpty())
                    otherExtensions.add(name + ": " + safe(others.toString()));
            }
        }
        if (!restricted.isEmpty())
            findings.add(blocking("ROW_LEVEL_ACCESS",
                                  "tables and views restricted to rows by DSE row-level access control (" +
                                  DseAccessControlCheck.RLAC_EXTENSION_KEY + "): " + list(restricted)));
        if (!otherExtensions.isEmpty())
            findings.add(info("TABLE_EXTENSIONS",
                              "tables and views with schema extensions other than " +
                              DseAccessControlCheck.RLAC_EXTENSION_KEY + ": " + list(otherExtensions)));
    }

    /** The message of an error, or the error itself without one, its names shown as {@link #safe} shows them. */
    private static String message(Throwable e)
    {
        return safe(e.getMessage() == null ? e.toString() : e.getMessage());
    }

    private static Set<String> setOrEmpty(UntypedResultSet.Row row, String column)
    {
        return row.has(column) ? row.getSet(column, UTF8Type.instance) : Set.of();
    }

    /** A schema name as a finding shows it, with control, format and separator characters as hexadecimal escapes. */
    @Nullable
    static String safe(@Nullable String name)
    {
        if (name == null)
            return null;
        StringBuilder shown = new StringBuilder(name.length());
        for (int i = 0; i < name.length(); )
        {
            int c = name.codePointAt(i);
            i += Character.charCount(c);
            int type = Character.getType(c);
            if (Character.isISOControl(c) || type == Character.FORMAT || type == Character.LINE_SEPARATOR ||
                type == Character.PARAGRAPH_SEPARATOR)
                shown.append(Character.isBmpCodePoint(c) ? String.format("\\u%04x", c) : String.format("\\U%08x", c));
            else
                shown.appendCodePoint(c);
        }
        return shown.toString();
    }

    private static String permissionsEntry(String role, String resource, Set<String> permissions)
    {
        Set<String> names = new TreeSet<>();
        for (String permission : permissions)
            names.add(safe(permission));
        return "role '" + safe(role) + "' on " + safe(resource) + ": " + names;
    }

    /** The feature of a keyspace of {@link DseNonCoreTraces#NON_CORE_KEYSPACES}; null for any other keyspace. */
    @Nullable
    private static String nonCoreKeyspaceFeature(String keyspace)
    {
        if (!DseNonCoreTraces.NON_CORE_KEYSPACES.contains(keyspace))
            return null;
        return keyspace.equals("dse_advrep") ? "DSE Advanced Replication" : "DSE Analytics, DSEFS and CFS";
    }

    /** {@code keyspace.name}, quoted where CQL needs it. */
    private static String qualified(String keyspace, String name)
    {
        return ColumnIdentifier.maybeQuote(safe(keyspace)) + '.' + ColumnIdentifier.maybeQuote(safe(name));
    }

    private static String viewTrace(String keyspace, String view, @Nullable String baseTable)
    {
        String quotedKeyspace = ColumnIdentifier.maybeQuote(keyspace);
        return quotedKeyspace + '.' + ColumnIdentifier.maybeQuote(view) + " (base table " + quotedKeyspace + '.' +
               (baseTable == null ? "?" : ColumnIdentifier.maybeQuote(baseTable)) + ')';
    }
}
