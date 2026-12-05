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
import javax.annotation.Nullable;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.CQLTypeParser;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableParams;
import org.apache.cassandra.schema.Types;
import org.apache.cassandra.service.DseAccessControlCheck;
import org.apache.cassandra.service.DseNonCoreTraces;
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
 * {@link KeyspaceParams#create}), so that what an upgraded node would fail to load is found here first. The rules on
 * DSE features are those of the startup checks of the DSE 6 compatibility mode ({@link DseNonCoreTraces},
 * {@link DseAccessControlCheck}), which refuse the same things on the first start of an upgraded node.
 */
final class SchemaInspector
{
    static final String SCHEMA = SchemaConstants.SCHEMA_KEYSPACE_NAME;
    /** DSE 6.8's tables of the schema of DSE Graph (Core engine) keyspaces, absent without graph keyspaces. */
    static final List<String> GRAPH_SCHEMA_TABLES = List.of("vertices", "edges");
    /** The DSE class of tiered storage, the only one of its hierarchy that a table names. */
    static final String TIERED_COMPACTION_STRATEGY = "org.apache.cassandra.db.compaction.TieredCompactionStrategy";
    static final String PROXY_PERMISSION_PREFIX = "PROXY.";
    /** The names of the tables DSE 6.8.65 and 6.9.26 encrypt while system_info_encryption is enabled in dse.yaml, sorted. */
    static final List<String> SYSTEM_INFO_ENCRYPTED_TABLE_NAMES = List.of("system.batches", "system.paxos", "system_backups.backup_configurations",
                                                                          "system_backups.backup_stores");
    /** The package of the replication strategies, which the class names of the schema's replication maps start with. */
    private static final String LOCATOR_PACKAGE = "org.apache.cassandra.locator.";
    private static final String NETWORK_TOPOLOGY_STRATEGY = "NetworkTopologyStrategy";
    private static final String SIMPLE_STRATEGY = "SimpleStrategy";
    private static final String EVERYWHERE_STRATEGY = "EverywhereStrategy";
    /** DSE core's own replicated keyspaces, which only DSE uses. */
    private static final Set<String> DSE_KEYSPACES = Set.of("dse_security", "dse_leases", "dse_perf", "dse_system", "dse_insights", "dse_audit",
                                                            "solr_admin", "system_backups");
    /** The code of the finding on the materialized views ({@link #checkViews}). */
    static final String MATERIALIZED_VIEW = "MATERIALIZED_VIEW";
    /** The code of the finding on the tables with vector columns ({@link #checkVectorColumns}). */
    static final String VECTOR_COLUMN = "VECTOR_COLUMN";
    /** The option of a vector SAI index that names its similarity function. */
    private static final String SIMILARITY_FUNCTION_OPTION = "similarity_function";
    /** How the messages of {@code VECTOR_COLUMN} start. */
    private static final String VECTOR_NOT_SUPPORTED = "ANN workloads and tables with VECTOR columns are not supported by " +
                                                       "the in-place upgrade from DSE 6.9 to HCD 2.0";

    private final List<File> dataDirectories;
    /** the DSEFS keyspace named in {@code dse.yaml}, when it is not DSE's default */
    @Nullable
    private final String dsefsKeyspace;
    /** the partitioner of the cluster, which every table of the schema has */
    private final IPartitioner partitioner;
    /**
     * whether dse.yaml enables system_info_encryption, whose finding then names the tables it encrypts
     * ({@link #SYSTEM_INFO_ENCRYPTED_TABLE_NAMES}); those are not to be decrypted by an ALTER TABLE, as DSE
     * sets their compression back itself at its first start with the setting off
     */
    private final boolean systemInfoEncryption;
    /** the nodes of each data center, this node included, as nodes/local and nodes/peers record them */
    private final Map<String, Integer> nodesByDataCenter;
    /** the nodes whose data center nodes/local and nodes/peers do not give, not counted in {@link #nodesByDataCenter} */
    private final int nodesWithoutDataCenter;
    /**
     * whether nodes/local and nodes/peers could both be read and trusted (a missing nodes/peers read as no peer; nodes/peers
     * not trusted as {@code NodeInspector.peersFileProblem} says: its attributes unreadable, the file changed while it was
     * read, a nodes/peers.old left, or a nodes/peers.txn left with the file missing; nor when its read failed,
     * {@code NodeInspector.peersReadFailure}, or when it is missing while nodetool status lists other nodes), so that
     * every node is either counted or without a data center
     */
    private final boolean nodesFilesRead;
    private final List<Finding> findings;

    private final Map<String, UntypedResultSet.Row> keyspaces = new TreeMap<>();
    private final Map<String, Map<String, UntypedResultSet.Row>> tables = new TreeMap<>();
    private final Map<String, Map<String, UntypedResultSet.Row>> views = new TreeMap<>();
    private final Map<String, Map<String, List<UntypedResultSet.Row>>> columns = new HashMap<>();
    private final Map<String, List<UntypedResultSet.Row>> types = new HashMap<>();
    private final List<UntypedResultSet.Row> indexes = new ArrayList<>();
    private final List<UntypedResultSet.Row> functions = new ArrayList<>();
    private final List<UntypedResultSet.Row> triggers = new ArrayList<>();
    private final List<UntypedResultSet.Row> droppedColumns = new ArrayList<>();
    private final Set<String> graphSchemaKeyspaces = new TreeSet<>();
    private final Map<String, TableMetadata> built = new HashMap<>();
    /** the tables of {@code system_schema} that could not be read, or that are required and absent */
    private final Set<String> schemaTablesNotRead = new TreeSet<>();

    /** whether the schema could be read; the summary depends on it */
    boolean schemaRead;
    /** the names of the materialized views to drop before the upgrade: every view outside the system keyspaces */
    final Set<String> viewsToDrop = new TreeSet<>();
    int keyspaceCount;
    int tableCount;
    int viewCount;
    /** the rows of {@code system_auth.role_permissions} in this node's replica */
    int rolePermissionsRows;
    /** whether {@code system_auth.role_permissions} could be read */
    boolean rolePermissionsRead;
    /** whether a directory of {@code system_auth.role_permissions} exists in the data directories */
    boolean rolePermissionsFound;

    SchemaInspector(List<File> dataDirectories, @Nullable String dsefsKeyspace, IPartitioner partitioner, boolean systemInfoEncryption,
                    Map<String, Integer> nodesByDataCenter, int nodesWithoutDataCenter, boolean nodesFilesRead,
                    List<Finding> findings)
    {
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
            checkKeyspaces();
            Map<String, Types> typesByKeyspace = checkTypes();
            checkTables(typesByKeyspace);
            checkIndexes();
            checkViews();
            checkVectorColumns();
            checkDroppedColumns();
            checkFunctions();
            checkTriggers();
            checkAuthReplication();
        }
        checkAccessControls();
    }

    /** The keyspaces of the schema, sorted. */
    List<String> keyspaceNames()
    {
        return new ArrayList<>(keyspaces.keySet());
    }

    /**
     * What the checks of DSE Search and Graph in the schema could not read: the schema, or the tables of it they read
     * that could not be read; empty when they read everything.
     */
    List<String> nonCoreInputsNotRead()
    {
        if (!schemaRead)
            return List.of("the schema");
        List<String> notRead = new ArrayList<>();
        for (String table : schemaTablesNotRead)
            if (table.equals(SchemaKeyspaceTables.INDEXES) || GRAPH_SCHEMA_TABLES.contains(table))
                notRead.add(SCHEMA + '.' + table);
        return notRead;
    }

    /**
     * What the check of the materialized views could not read: the schema or {@code system_schema.views}; empty when
     * it read everything.
     */
    List<String> viewInputsNotRead()
    {
        if (!schemaRead)
            return List.of("the schema");
        List<String> notRead = new ArrayList<>();
        if (schemaTablesNotRead.contains(SchemaKeyspaceTables.VIEWS))
            notRead.add(SCHEMA + '.' + SchemaKeyspaceTables.VIEWS);
        return notRead;
    }

    /**
     * What the checks of the DSE access controls in the schema and in {@code system_auth.role_permissions} could not
     * read; empty when they read everything.
     */
    List<String> accessControlInputsNotRead()
    {
        List<String> notRead = new ArrayList<>();
        if (!schemaRead)
            notRead.add("the schema");
        if (!rolePermissionsRead || !rolePermissionsFound)
            notRead.add("system_auth." + AuthKeyspace.ROLE_PERMISSIONS);
        return notRead;
    }

    // ---- reading ----

    private boolean readSchema()
    {
        List<String> unreadable = new ArrayList<>();
        List<String> missing = new ArrayList<>();
        DseTableReader.TableRows keyspaceRows = read(SchemaKeyspaceTables.KEYSPACES, List.of("keyspace_name"), List.of(), unreadable, missing, true);
        DseTableReader.TableRows tableRows = read(SchemaKeyspaceTables.TABLES, List.of("keyspace_name"), List.of("table_name"), unreadable, missing, true);
        DseTableReader.TableRows columnRows = read(SchemaKeyspaceTables.COLUMNS, List.of("keyspace_name"), List.of("table_name", "column_name"), unreadable, missing, true);
        DseTableReader.TableRows viewRows = read(SchemaKeyspaceTables.VIEWS, List.of("keyspace_name"), List.of("view_name"), unreadable, missing, false);
        DseTableReader.TableRows typeRows = read(SchemaKeyspaceTables.TYPES, List.of("keyspace_name"), List.of("type_name"), unreadable, missing, false);
        DseTableReader.TableRows indexRows = read(SchemaKeyspaceTables.INDEXES, List.of("keyspace_name"), List.of("table_name", "index_name"), unreadable, missing, false);
        DseTableReader.TableRows functionRows = read(SchemaKeyspaceTables.FUNCTIONS, List.of("keyspace_name"), List.of("function_name", "argument_types"), unreadable, missing, false);
        DseTableReader.TableRows triggerRows = read(SchemaKeyspaceTables.TRIGGERS, List.of("keyspace_name"), List.of("table_name", "trigger_name"), unreadable, missing, false);
        DseTableReader.TableRows droppedRows = read(SchemaKeyspaceTables.DROPPED_COLUMNS, List.of("keyspace_name"), List.of("table_name", "column_name"), unreadable, missing, false);
        List<DseTableReader.TableRows> graphRows = new ArrayList<>();
        for (String graphTable : GRAPH_SCHEMA_TABLES)
            graphRows.add(read(graphTable, List.of("keyspace_name"), List.of(), unreadable, missing, false));

        if (!missing.isEmpty())
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "no data directory holds " + list(missing) + " (data directories " + dataDirectories + "), so the schema cannot be checked"));
        if (!unreadable.isEmpty())
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "cannot read " + list(unreadable) + ", so the schema cannot be checked completely"));
        if (keyspaceRows == null || tableRows == null || columnRows == null)
            return false;
        if (keyspaceRows.rows.isEmpty())
        {
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "system_schema.keyspaces holds no row in " + dataDirectories + " (sstables " + keyspaceRows.sstables + "), which no DSE node has"));
            return false;
        }

        for (UntypedResultSet.Row row : keyspaceRows.rows)
            keyspaces.put(row.getString("keyspace_name"), row);
        for (UntypedResultSet.Row row : tableRows.rows)
            tables.computeIfAbsent(row.getString("keyspace_name"), k -> new TreeMap<>()).put(row.getString("table_name"), row);
        for (UntypedResultSet.Row row : columnRows.rows)
            columns.computeIfAbsent(row.getString("keyspace_name"), k -> new HashMap<>()).computeIfAbsent(row.getString("table_name"), k -> new ArrayList<>()).add(row);
        if (viewRows != null)
            for (UntypedResultSet.Row row : viewRows.rows)
                views.computeIfAbsent(row.getString("keyspace_name"), k -> new TreeMap<>()).put(row.getString("view_name"), row);
        if (typeRows != null)
            for (UntypedResultSet.Row row : typeRows.rows)
                types.computeIfAbsent(row.getString("keyspace_name"), k -> new ArrayList<>()).add(row);
        if (indexRows != null)
            indexes.addAll(indexRows.rows);
        if (functionRows != null)
            functions.addAll(functionRows.rows);
        if (triggerRows != null)
            triggers.addAll(triggerRows.rows);
        if (droppedRows != null)
            droppedColumns.addAll(droppedRows.rows);
        for (DseTableReader.TableRows rows : graphRows)
            if (rows != null)
                for (UntypedResultSet.Row row : rows.rows)
                    graphSchemaKeyspaces.add(row.getString("keyspace_name"));
        keyspaceCount = keyspaces.size();
        tableCount = tables.values().stream().mapToInt(Map::size).sum();
        viewCount = views.values().stream().mapToInt(Map::size).sum();
        return true;
    }

    /** Reads a table of {@code system_schema}; null when it cannot be read, or when it is required and absent. */
    @Nullable
    private DseTableReader.TableRows read(String table, List<String> partitionKey, List<String> clustering, List<String> unreadable, List<String> missing, boolean required)
    {
        try
        {
            DseTableReader.TableRows rows = DseTableReader.read(dataDirectories, SCHEMA, table, partitionKey, clustering);
            if (required && !rows.found)
            {
                missing.add(SCHEMA + '.' + table);
                schemaTablesNotRead.add(table);
                return null;
            }
            return rows;
        }
        catch (Exception e)
        {
            unreadable.add(SCHEMA + '.' + table + " (" + e + ')');
            schemaTablesNotRead.add(table);
            return null;
        }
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
            if (feature != null)
                nonCore.computeIfAbsent(feature, f -> new ArrayList<>()).add(name);
            if (row.has("graph_engine"))
                graph.add(name + " (graph_engine " + row.getString("graph_engine") + ')');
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
                                  entry.getKey() + " keyspaces: " + list(entry.getValue()) + "; HCD 2.0 supports only DSE core (the Cassandra workload), " +
                                  "and an upgraded node refuses to start while they exist, even when empty"));
        Set<String> graphTraces = new TreeSet<>(graph);
        for (String keyspace : graphSchemaKeyspaces)
            if (!keyspaces.containsKey(keyspace) || !keyspaces.get(keyspace).has("graph_engine"))
                graphTraces.add(keyspace + " (rows in system_schema.vertices or system_schema.edges)");
        if (!graphTraces.isEmpty())
            findings.add(blocking("GRAPH_KEYSPACE",
                                  "DSE Graph keyspaces: " + list(graphTraces) + "; HCD 2.0 does not support DSE Graph, and an upgraded node refuses to start while they exist"));
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_KEYSPACE",
                                  "keyspaces whose replication HCD 2.0 cannot load: " + list(unloadable)));
    }

    /**
     * Blocks unless {@code system_auth} gives every data center of {@code nodes/local} and {@code nodes/peers} replicas
     * whose {@code LOCAL_QUORUM} its nodes can meet: an upgraded node reads it at that level when it starts. The quorum
     * is checked only when the data center of every node is known.
     */
    private void checkAuthReplication()
    {
        UntypedResultSet.Row row = keyspaces.get(SchemaConstants.AUTH_KEYSPACE_NAME);
        if (row == null)
        {
            findings.add(blocking("SYSTEM_AUTH_REPLICATION", "the schema read from this node's sstables has no system_auth keyspace"));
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
            findings.add(blocking("SYSTEM_AUTH_REPLICATION", "the replication of system_auth is " + cql(replication) + ": " +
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
                problems.add("SimpleStrategy does not place replicas in each of the data centers " + list(nodesByDataCenter.keySet()));
            else
                for (String dataCenter : nodesByDataCenter.keySet())
                    replicasByDataCenter.put(dataCenter, factor);
        }
        else if (NETWORK_TOPOLOGY_STRATEGY.equals(className))
        {
            boolean anyReplica = false;
            for (Map.Entry<String, String> option : replication.entrySet())
            {
                Integer replicas = replicas(option.getValue());
                anyReplica |= !option.getKey().equals("class") && replicas != null && replicas > 0;
            }
            for (String dataCenter : nodesByDataCenter.keySet())
            {
                String listed = replication.get(dataCenter);
                Integer replicas = listed == null ? null : replicas(listed);
                if (replicas == null || replicas == 0)
                    problems.add(dataCenter + " has no replica");
                else
                    replicasByDataCenter.put(dataCenter, replicas);
            }
            if (nodesByDataCenter.isEmpty() && !anyReplica)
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
            problems.add(replication.containsKey("class") ? "its class " + className + " is not supported" : "it has no replication class");
        }
        if (countsExact())
        {
            for (Map.Entry<String, Integer> entry : replicasByDataCenter.entrySet())
            {
                int nodes = nodesByDataCenter.get(entry.getKey());
                if (entry.getValue() / 2 + 1 > nodes)
                    problems.add(entry.getKey() + " has " + entry.getValue() + " replicas and " + nodes + " node(s), fewer than its LOCAL_QUORUM");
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
        return className.startsWith(LOCATOR_PACKAGE) ? className.substring(LOCATOR_PACKAGE.length()) : className;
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
                                row.has("field_names") ? row.getFrozenList("field_names", UTF8Type.instance) : List.of(),
                                row.has("field_types") ? row.getFrozenList("field_types", UTF8Type.instance) : List.of());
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
                if (SchemaConstants.AUTH_KEYSPACE_NAME.equals(keyspace.getKey()) && SchemaConstants.LEGACY_AUTH_TABLES.contains(entry.getKey()))
                    legacyAuth.add(name);
                Set<TableMetadata.Flag> flags = Collections.emptySet();
                try
                {
                    flags = TableMetadata.Flag.fromStringSet(row.has("flags") ? row.getFrozenSet("flags", UTF8Type.instance) : Set.of());
                    if (!TableMetadata.Flag.isCQLTable(flags))
                        compact.add(name + " (flags " + new TreeSet<>(TableMetadata.Flag.toStringSet(flags)) + ')');
                }
                catch (RuntimeException e)
                {
                    unloadableTables.add(name + ": flags " + message(e));
                }
                List<String> encryptedList = SYSTEM_INFO_ENCRYPTED_TABLE_NAMES.contains(name) ? systemInfoEncrypted : encrypted;
                TableParams params = checkTableParams(keyspace.getKey(), entry.getKey(), row, tiered, encryptedList, unloadableClasses, unloadableTables);
                TableMetadata metadata = build(keyspace.getKey(), entry.getKey(), row, flags, params, typesByKeyspace,
                                               unloadableTables);
                if (metadata != null)
                    built.put(name, metadata);
            }
        }
        if (!tiered.isEmpty())
            findings.add(blocking("TIERED_STORAGE",
                                  "tables using DSE tiered storage: " + list(tiered) + "; HCD 2.0 does not have it"));
        if (!encrypted.isEmpty())
            findings.add(blocking("TDE_TABLE",
                                  "encrypted (TDE) tables: " + list(encrypted) + "; the upgrade applies to clusters " +
                                  "without encrypted tables"));
        // with the setting on, the finding of dse.yaml's system_info_encryption names these tables and their remedy
        if (!systemInfoEncrypted.isEmpty() && !systemInfoEncryption)
            findings.add(blocking("TDE_TABLE",
                                  "tables that system_info_encryption of dse.yaml encrypted, whose schema still names an encrypting compression " +
                                  "although dse.yaml does not enable it here, or could not be read: " + list(systemInfoEncrypted) + "; DSE sets " +
                                  "their compression back to LZ4Compressor at its first start with the setting off (not done yet on this node, or, " +
                                  "for system_backups, another node started with it on since then; or system_schema not flushed since), and " +
                                  "their sstables stay encrypted until they are rewritten"));
        if (!unloadableClasses.isEmpty())
            findings.add(blocking("UNLOADABLE_CLASS",
                                  "tables with a compaction or compression class HCD 2.0 cannot load: " + list(unloadableClasses)));
        if (!unloadableTables.isEmpty())
            findings.add(blocking("UNLOADABLE_TABLE",
                                  "tables HCD 2.0 cannot load: " + list(unloadableTables)));
        if (!compact.isEmpty())
            findings.add(blocking("COMPACT_STORAGE",
                                  "tables with COMPACT STORAGE: " + list(compact)));
        if (!legacyAuth.isEmpty())
            findings.add(blocking("LEGACY_AUTH_TABLES",
                                  "legacy authentication tables: " + list(legacyAuth) + "; HCD 2.0 refuses to start while they exist"));
    }

    /**
     * The parameters of a table row, as the schema load of an upgraded node reads them; the compaction and
     * compression classes are checked first, so that the finding names them. Null when they cannot be loaded.
     */
    @Nullable
    private TableParams checkTableParams(String keyspaceName, String tableName, UntypedResultSet.Row row, List<String> tiered, List<String> encrypted, List<String> unloadableClasses, List<String> unloadableTables)
    {
        String name = keyspaceName + '.' + tableName;
        boolean classesLoad = true;
        Map<String, String> compaction = row.has("compaction") ? row.getFrozenTextMap("compaction") : Map.of();
        Map<String, String> compression = row.has("compression") ? row.getFrozenTextMap("compression") : Map.of();
        String compactionClass = compaction.get("class");
        String compressionClass = compression.containsKey("class") ? compression.get("class") : compression.get("sstable_compression");
        if (compressionClass != null && compressionClass.toLowerCase().contains("encrypt"))
        {
            encrypted.add(name + " (compression class " + compressionClass + ')');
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
                unloadableClasses.add(name + ": compression " + compression + " (" + message(e) + ')');
                classesLoad = false;
            }
        }
        if (compactionClass != null && (compactionClass.equals(TIERED_COMPACTION_STRATEGY) || compactionClass.equals("TieredCompactionStrategy")))
        {
            tiered.add(name + " (compaction class " + compactionClass + ')');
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
                unloadableClasses.add(name + ": compaction class " + compactionClass + " (" + message(e) + ')');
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
            unloadableTables.add(name + ": table options (" + e + ')');
            return null;
        }
    }

    /** The metadata of a table, as the schema load builds it; null, with the reason recorded, when not built. */
    @Nullable
    private TableMetadata build(String keyspace, String table, UntypedResultSet.Row row, Set<TableMetadata.Flag> flags, @Nullable TableParams params,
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
            TableMetadata.Builder builder = TableMetadata.builder(keyspace, table, TableId.fromUUID(row.getUUID("id"))).partitioner(partitioner);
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
        ColumnMetadata.ClusteringOrder order = ColumnMetadata.ClusteringOrder.valueOf(row.getString("clustering_order").toUpperCase());
        AbstractType<?> type = CQLTypeParser.parse(keyspace, row.getString("type"), types);
        if (order == ColumnMetadata.ClusteringOrder.DESC)
            type = ReversedType.getInstance(type);
        ColumnIdentifier name = new ColumnIdentifier(row.getBytes("column_name_bytes"), row.getString("column_name"));
        return new ColumnMetadata(keyspace, table, name, type, row.getInt("position"), kind, null);
    }

    // ---- indexes ----

    private void checkIndexes()
    {
        List<String> search = new ArrayList<>();
        List<String> unloadable = new ArrayList<>();
        for (UntypedResultSet.Row row : indexes)
        {
            String name = row.getString("keyspace_name") + '.' + row.getString("table_name") + '.' + row.getString("index_name");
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
                search.add(name + " (" + expanded + ')');
                continue;
            }
            String problem = indexClassProblem(expanded);
            if (problem != null)
                unloadable.add(name + " (" + expanded + problem + ')');
        }
        if (!search.isEmpty())
            findings.add(blocking("SEARCH_INDEX",
                                  "DSE Search indexes: " + list(search) + "; HCD 2.0 does not support DSE Search, and an upgraded node refuses to start with them"));
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_CLASS",
                                  "indexes of a class HCD 2.0 cannot load: " + list(unloadable) +
                                  "; an upgraded node refuses to start with them"));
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
     * Blocks on every materialized view outside the system keyspaces: the in-place upgrade does not support them, and
     * an upgraded node refuses to start while its schema holds one ({@link DseNonCoreTraces}).
     */
    private void checkViews()
    {
        List<String> found = new ArrayList<>();
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : views.entrySet())
        {
            if (SchemaConstants.isSystemKeyspace(keyspace.getKey()))
                continue;
            for (Map.Entry<String, UntypedResultSet.Row> entry : keyspace.getValue().entrySet())
            {
                String keyspaceName = safe(keyspace.getKey());
                viewsToDrop.add(ColumnIdentifier.maybeQuote(keyspaceName) + '.' +
                                ColumnIdentifier.maybeQuote(safe(entry.getKey())));
                UntypedResultSet.Row row = entry.getValue();
                String baseTable = row.has("base_table_name") ? safe(row.getString("base_table_name")) : null;
                found.add(viewTrace(keyspaceName, safe(entry.getKey()), baseTable));
            }
        }
        if (!found.isEmpty())
            findings.add(blocking(MATERIALIZED_VIEW,
                                  "materialized views: " + list(found) + "; the in-place upgrade to HCD 2.0 does " +
                                  "not support materialized views, and an upgraded node refuses to start while its " +
                                  "schema holds one"));
    }

    // ---- vector columns ----

    /**
     * Blocks on every table of a keyspace outside the system keyspaces and DSE core's own keyspaces that has a column
     * of the vector type, at any depth of its declared type (in a collection, frozen or not, as a key or a value, in a
     * tuple or in a field of a user type), whatever the kind of the column (partition key, clustering, static or
     * regular): ANN workloads, and tables with vector columns, are not supported by the in-place upgrade from DSE 6.9
     * to HCD 2.0. One finding per table, naming its vector columns with their declared types, the indexes on them (the
     * vector SAI indexes of ANN queries among them), its dropped vector columns, and its indexes whose target does not
     * parse (which cannot be told to be on a vector column or not). A table whose only vector columns are dropped ones
     * ({@code system_schema.dropped_columns}) gets a warning instead: the sstables written before the drop may still
     * hold their data until they are rewritten, which no check here can see. DSE 6.9 stores the type of a vector column
     * in its CQL form, {@code vector<float, 3>} (as DSE 6.9.26's {@code
     * CQL3Type.Vector} writes it; read in its code, not captured from a node), which {@link CQLTypeParser} reads as
     * {@link org.apache.cassandra.db.marshal.VectorType}; DSE 6.8 has no vector type. A table HCD 2.0 cannot load is
     * {@code UNLOADABLE_TABLE}'s, its current columns not checked here.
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
                if (!table.keyspace.equals(row.getString("keyspace_name")) || !table.name.equals(row.getString("table_name")))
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
                                                     : "kind " + (row.has("kind") ? row.getString("kind") : "unknown")) +
                                  (similarity == null ? "" : ", " + SIMILARITY_FUNCTION_OPTION + ' ' + safe(similarity)) +
                                  ')');
            }
            String name = table.keyspace + '.' + table.name;
            List<String> dropped = droppedByTable.getOrDefault(name, List.of());
            blocked.add(name);
            findings.add(blocking(VECTOR_COLUMN,
                                  VECTOR_NOT_SUPPORTED + ": the table " + name + " has the vector column" +
                                  (vectorColumns.size() == 1 ? " " : "s ") + String.join(", ", shown) +
                                  (indexesOnThem.isEmpty() ? "" : "; the indexes on " + them + ": " + String.join(", ", indexesOnThem)) +
                                  (dropped.isEmpty() ? "" : "; its dropped vector column" + (dropped.size() == 1 ? ": " : "s: ") +
                                                            String.join(", ", dropped)) +
                                  (unparsedTargets.isEmpty() ? "" : "; its indexes whose target does not parse: " +
                                                                    String.join(", ", unparsedTargets))));
        }
        droppedByTable.forEach((name, dropped) -> {
            if (!blocked.contains(name))
                findings.add(warning(VECTOR_COLUMN,
                                     VECTOR_NOT_SUPPORTED + ": the table " + name + " has the dropped vector column" +
                                     (dropped.size() == 1 ? " " : "s ") + String.join(", ", dropped) + ", whose data " +
                                     "the sstables written before the drop may still hold"));
        });
    }

    /** Whether the vector check leaves the tables of {@code keyspace} out: the system keyspaces and DSE core's own. */
    private static boolean leftOutOfVectorCheck(String keyspace)
    {
        return SchemaConstants.isSystemKeyspace(keyspace) || DSE_KEYSPACES.contains(keyspace);
    }

    /** Whether {@code type} is a vector or holds one, at any depth (collections, tuples, user types, reversed types). */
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
                unloadable.add(name + " (type " + (row.has("type") ? row.getString("type") : null) + ": " + message(e) + ')');
            }
        }
        if (!unloadable.isEmpty())
            findings.add(blocking("UNLOADABLE_TABLE",
                                  "dropped columns of a type HCD 2.0 cannot load (the schema load parses them too): " + list(unloadable)));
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
            List<String> arguments = row.has("argument_types") ? row.getFrozenList("argument_types", UTF8Type.instance) : List.of();
            String name = row.getString("keyspace_name") + '.' + safe(row.getString("function_name")) + '(' + safe(String.join(", ", arguments)) + ')';
            if ("javascript".equalsIgnoreCase(language))
                javascript.add(name);
            else
                other.add(name + " (language " + safe(language) + ')');
        }
        if (!javascript.isEmpty())
            findings.add(blocking("JAVASCRIPT_UDF",
                                  "user-defined functions written in JavaScript: " + list(javascript) + "; HCD 2.0 runs Java functions only"));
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
            found.add(row.getString("keyspace_name") + '.' + row.getString("table_name") + '.' + safe(row.getString("trigger_name")) + " (class " +
                      safe(options.get("class")) + ')');
        }
        if (!found.isEmpty())
            findings.add(warning("TRIGGER",
                                 "triggers: " + list(found)));
    }

    // ---- access controls ----

    private void checkAccessControls()
    {
        checkRowLevelTables();
        DseTableReader.TableRows rows;
        try
        {
            rows = DseTableReader.read(dataDirectories, SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS, List.of("role"), List.of("resource"));
        }
        catch (Exception e)
        {
            findings.add(blocking("UNREADABLE_SCHEMA",
                                  "cannot read system_auth." + AuthKeyspace.ROLE_PERMISSIONS + " (" + e + "), so the DSE access controls this software does not " +
                                  "enforce cannot be checked"));
            return;
        }
        rolePermissionsRows = rows.rows.size();
        rolePermissionsRead = true;
        rolePermissionsFound = rows.found;
        if (!rows.found)
            findings.add(warning("NO_ROLE_PERMISSIONS",
                                 "no data directory holds system_auth." + AuthKeyspace.ROLE_PERMISSIONS + ", which DSE creates on every node: the DSE access " +
                                 "controls cannot be checked on this node"));
        else if (rows.sstables.isEmpty())
            findings.add(info("NO_ROLE_PERMISSIONS",
                              "system_auth." + AuthKeyspace.ROLE_PERMISSIONS + " has no sstable on this node (it holds no replica of a partition, or " +
                              "nothing was flushed yet): the reports of the other nodes cover the grants"));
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
            Set<String> permissions = row.has("permissions") ? row.getSet("permissions", UTF8Type.instance) : Set.of();
            if (row.has(DseAccessControlCheck.RESTRICTED_COLUMN) && !row.getSet(DseAccessControlCheck.RESTRICTED_COLUMN, UTF8Type.instance).isEmpty())
                restrictions.add(permissionsEntry(role, resource, row.getSet(DseAccessControlCheck.RESTRICTED_COLUMN, UTF8Type.instance)));
            if (row.has(DseAccessControlCheck.GRANTABLES_COLUMN) && !row.getSet(DseAccessControlCheck.GRANTABLES_COLUMN, UTF8Type.instance).isEmpty())
                delegations.add(permissionsEntry(role, resource, row.getSet(DseAccessControlCheck.GRANTABLES_COLUMN, UTF8Type.instance)));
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
        for (List<String> entries : List.of(restrictions, rowGrants, proxy, delegations, lone, unknownPermissions, unknownResources))
            Collections.sort(entries);
        if (!restrictions.isEmpty())
            findings.add(blocking("RESTRICT",
                                  "DSE RESTRICT entries in system_auth.role_permissions: " + list(restrictions) + "; HCD 2.0 does not enforce them, so ignored " +
                                  "they would grant access, and an upgraded node refuses to start while they exist"));
        if (!rowGrants.isEmpty())
            findings.add(blocking("ROW_LEVEL_ACCESS",
                                  "DSE row-level access control grants in system_auth.role_permissions: " + list(rowGrants) + "; HCD 2.0 does not enforce them"));
        // DSE grants every permission of a role to the role that creates it, PROXY.LOGIN and PROXY.EXECUTE included, so
        // these rows exist on most clusters whether or not an application logs in by proxy: a warning, not a refusal
        if (!proxy.isEmpty())
            findings.add(warning("PROXY_GRANT",
                                 "DSE proxy authentication grants (DSE also grants them to the creator of every role): " + list(proxy) + "; HCD 2.0 has no " +
                                 "proxy login or proxy execution, so an application relying on them cannot log in or run as the proxied role once its " +
                                 "coordinator runs HCD 2.0"));
        if (!delegations.isEmpty())
            findings.add(warning("DELEGATION",
                                 "DSE AUTHORIZE FOR delegations (grantables): " + list(delegations) + "; HCD 2.0 drops them, so these roles can no longer grant " +
                                 "those permissions"));
        if (!lone.isEmpty())
            findings.add(warning("LONE_WRITE_GRANT",
                                 "DSE UPDATE or TRUNCATE granted alone: " + list(lone) + "; HCD 2.0 has MODIFY only, which grants both, so it " +
                                 "drops these grants rather than widen them, and the roles lose them"));
        if (!unknownPermissions.isEmpty())
            findings.add(warning("DSE_ONLY_PERMISSION",
                                 "DSE permissions HCD 2.0 does not have, which it ignores: " + list(unknownPermissions)));
        if (!unknownResources.isEmpty())
            findings.add(warning("DSE_ONLY_RESOURCE",
                                 "grants on DSE resources HCD 2.0 does not have, which it ignores: " + list(unknownResources)));
        if (!rows.rows.isEmpty())
            findings.add(info("AUTH_REPLICA",
                              "system_auth.role_permissions was read from this node's replica (" + rows.rows.size() + " rows): a node holds only the " +
                              "partitions it replicates, so check the reports of every node"));
    }

    private void checkRowLevelTables()
    {
        List<String> restricted = new ArrayList<>();
        List<String> otherExtensions = new ArrayList<>();
        for (Map.Entry<String, Map<String, UntypedResultSet.Row>> keyspace : tables.entrySet())
        {
            for (Map.Entry<String, UntypedResultSet.Row> entry : keyspace.getValue().entrySet())
            {
                UntypedResultSet.Row row = entry.getValue();
                if (!row.has("extensions"))
                    continue;
                Map<String, ByteBuffer> extensions = row.getFrozenMap("extensions", UTF8Type.instance, BytesType.instance);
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
                                  "tables restricted to rows by DSE row-level access control (" + DseAccessControlCheck.RLAC_EXTENSION_KEY + "): " +
                                  list(restricted) + "; HCD 2.0 does not enforce it"));
        if (!otherExtensions.isEmpty())
            findings.add(info("TABLE_EXTENSIONS",
                              "tables with schema extensions other than " + DseAccessControlCheck.RLAC_EXTENSION_KEY + ", kept and not interpreted by HCD 2.0: " +
                              list(otherExtensions)));
    }

    /** The message of an error, or the error itself when it has none, with the names it quotes shown as {@link #safe} shows them. */
    private static String message(Throwable e)
    {
        return safe(e.getMessage() == null ? e.toString() : e.getMessage());
    }

    /**
     * A name of the schema as a finding shows it: as it is, but for the control, format and line or paragraph separator
     * characters a quoted identifier or an option may hold, each written as a backslash, then a u and four hexadecimal
     * digits, or a U and eight for a character beyond the basic multilingual plane.
     */
    @Nullable
    static String safe(@Nullable String name)
    {
        if (name == null)
            return null;
        StringBuilder shown = new StringBuilder(name.length());
        name.codePoints().forEach(c -> {
            int type = Character.getType(c);
            if (Character.isISOControl(c) || type == Character.FORMAT || type == Character.LINE_SEPARATOR || type == Character.PARAGRAPH_SEPARATOR)
                shown.append(Character.isBmpCodePoint(c) ? String.format("\\u%04x", c) : String.format("\\U%08x", c));
            else
                shown.appendCodePoint(c);
        });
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

    private static String viewTrace(String keyspace, String view, @Nullable String baseTable)
    {
        String quotedKeyspace = ColumnIdentifier.maybeQuote(keyspace);
        return quotedKeyspace + '.' + ColumnIdentifier.maybeQuote(view) + " (base table " + quotedKeyspace + '.' +
               (baseTable == null ? "?" : ColumnIdentifier.maybeQuote(baseTable)) + ')';
    }
}
