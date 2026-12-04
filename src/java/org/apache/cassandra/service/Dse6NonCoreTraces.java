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

import java.lang.invoke.MethodHandles;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Dse51SystemTables;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.gms.Dse51GossipStates;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence;
import org.apache.cassandra.nodes.DseNodeWorkloads;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS;

/**
 * In the DSE 6 compatibility mode, refuses to start while the node finds any trace of the DSE features
 * this software does not support and never will: DSE Search (Solr), DSE Graph, DSE Analytics (Spark, Hive), DSEFS and
 * CFS, and DSE Advanced Replication. Only DSE core, the Cassandra workload, is upgraded. The traces, even empty
 * ones:
 * <ul>
 *     <li>a DSE workload other than {@code Cassandra} in DSE's {@code nodes/local} (this node) or {@code nodes/peers}
 *     (its peers, as DSE last recorded them): a {@code workloads} set with a workload other than {@code Cassandra}
 *     and {@code Unknown}, {@code graph = true}, or a legacy {@code workload} string other than {@code Cassandra} and
 *     {@code Unknown}. {@code Unknown} is DSE's placeholder for a workload it does not know yet, not a feature: it is
 *     not a trace, so that the entry DSE may keep for a peer already upgraded to this software (which gossips no DSE
 *     workload) cannot block the next node of the upgrade; a node that ran another workload names it in its own
 *     {@code nodes/local}, which it checks when it is upgraded;</li>
 *     <li>DSE Search: an index of a DSE Search class ({@code com.datastax.bdp.search.solr.*}, and the
 *     {@code com.datastax.bdp.cassandra.index.solr.*} names this software also knows as DSE indexes, see
 *     {@code CreateIndexStatement.DSE_INDEXES}), a {@code solr.data} directory in a data directory;</li>
 *     <li>DSE Graph: a keyspace whose {@code graph_engine} in {@code system_schema.keyspaces} is not null;</li>
 *     <li>DSE Analytics, DSEFS and CFS: the keyspaces {@code dse_analytics}, {@code HiveMetaStore}, {@code dsefs},
 *     {@code cfs} and {@code cfs_archive};</li>
 *     <li>DSE Advanced Replication: the keyspace {@code dse_advrep}.</li>
 * </ul>
 * The check also refuses a custom index of any other class {@code SecondaryIndexManager} cannot build an index of when
 * the keyspace is opened (after the expansion of the aliases: DSE 6.8's name of SAI is one): a class not found, unless
 * {@code cassandra.index.unknown_custom_class.ignore} is set, which loads it as a no-op index; a class found that is
 * not a concrete index class, public in its class file, with a public constructor of an index, whatever the
 * properties. The classes are not initialized, so one whose static initializer fails is not seen. It refuses as well
 * a materialized view in a keyspace other than the system keyspaces: the in-place upgrade from DSE does not support
 * materialized views, so no sstable of a DSE view is ever opened.
 * Not traces: DSE core's own keyspaces ({@code dse_system}, {@code dse_system_local}, {@code dse_security},
 * {@code dse_perf}, {@code dse_leases}, {@code dse_insights}, {@code dse_insights_local}, {@code dse_audit}), the
 * system keyspaces, and {@code solr_admin}: DSE core creates it on every node, whatever its workload (it is
 * in the schema of a single-node Cassandra-workload DSE 6.9.26 cluster, see
 * {@code test/data/dse-compat/schema/dse-6.9.26/describe-schema.txt}; DSE 6.9's {@code SolrKeyspace} is in
 * {@code dse-core}), so its presence tells nothing about DSE Search. What {@code dse.yaml} relocates is not seen,
 * since this software does not read {@code dse.yaml}: a DSEFS keyspace renamed by {@code dsefs_options.keyspace_name},
 * a Solr data directory moved by {@code solr_data_dir}, the log directory of Advanced Replication
 * ({@code advanced_replication_options.advanced_replication_directory}); the DSE Search indexes, the workloads and
 * {@code dse_advrep} still are.
 * <p>
 * One refusal lists every trace found, grouped by feature, with what removes each on DSE; a DSE file that cannot be
 * read is listed as well, and the collection goes on. The entries of {@code nodes/peers} may be stale: DSE records a
 * peer's workloads when that peer gossips them, and this software never rewrites the file, so the entry of a node
 * restarted as a Cassandra-only node while this node was down keeps its old workloads.
 * {@code cassandra.storage_compatibility_mode.ignore_dse_peer_workloads=true} ignores those entries only (and an
 * unreadable {@code nodes/peers}), with a warning on every start; every other trace describes this node's own disk or
 * the schema of the whole cluster, is never stale, and has no override. An absent {@code nodes/local} or
 * {@code nodes/peers} holds no workload to check: it is not a trace, and is not reported. With {@code NONE} nothing
 * is read or checked.
 * <p>
 * The check runs at startup once the schema is loaded from disk and before the keyspaces of the schema are opened, so
 * that no index of a DSE Search class, or of another class this software cannot load, is instantiated
 * ({@code SecondaryIndexManager} refuses a DSE Search one in this mode whatever the properties, any other unless
 * {@code cassandra.index.unknown_custom_class.ignore} lets it load it as a no-op index). As for the other startup
 * refusals of the mode, the node has written its first files by then (the import of DSE's node metadata, its local
 * metadata, commit log segments), so a refused node goes back to DSE by a rollback, which the refusal names.
 * <p>
 * In {@code storage_compatibility_mode: DSE_5_1} ({@link #verifyDse51AtStartup}) the traces are those DSE 5.1.51
 * leaves, read from the rows of {@code system_schema} before the schema is loaded, whose load fails on some of them
 * (a compaction class of DSE, a keyspace of {@code LocalStrategy} of DSE Graph) with an error that names no DSE
 * feature:
 * <ul>
 *     <li>the workloads DSE 5.1 stored in {@code system.local} (this node) and {@code system.peers} (its peers), as
 *     this node read them at its first start in the mode ({@code Dse51SystemTables.stored()}: read once, not
 *     refreshed, so an entry of a peer can be stale as one of DSE 6's {@code nodes/peers}, and the same override
 *     ignores the entries of the peers only), with the same rule as DSE 6's;</li>
 *     <li>the keyspaces of DSE 6's list, and {@code spark_system} (DSE Analytics) and {@code solr_admin} (DSE Search,
 *     which creates it on DSE 5.1, where DSE core does not);</li>
 *     <li>DSE Graph: the three keyspaces of a graph, {@code <graph>}, {@code <graph>_system} and {@code <graph>_pvt},
 *     and a keyspace {@code <graph>_pvt} of {@code LocalStrategy} (DSE 5.1 has no {@code graph_engine});</li>
 *     <li>DSE Search: an index of a DSE Search class, a {@code solr.data} directory, as for DSE 6;</li>
 *     <li>a custom index of a class this software cannot load (a SASI index among them), with the same rule as in
 *     {@code DSE_6};</li>
 *     <li>DSE tiered storage and in-memory tables: a table compacted by {@code TieredCompactionStrategy} or
 *     {@code MemoryOnlyStrategy} (DSE classes this software does not have).</li>
 * </ul>
 * The same read refuses a materialized view outside the system keyspaces, whatever its options, as
 * {@code DSE_6} does, and, in a group of its own since it is no DSE feature, a table compacted by
 * {@code DateTieredCompactionStrategy}, the class of Apache Cassandra 3.11 that DSE 5.1.51 has and this software no
 * longer has, whose load would fail too: the remedy is to alter it to {@code TimeWindowCompactionStrategy} on DSE 5.1.
 * Once the node has joined and gossip has settled, {@link #verifyDse51GossipedWorkloads} refuses the start too when a
 * DSE 5.1 peer gossips a workload other than {@code Cassandra} (live values, which the override does not cover), and
 * the status task of {@code DseUpgradeGuards} checks them again periodically ({@link #recheckDse51GossipedWorkloads}).
 * The preflight tool gathers the same traces of a DSE 5.1 node, offline, with the same rules ({@link Dse51Markers}),
 * but the materialized views and the custom indexes this software cannot load, which its schema inspection reports.
 */
public final class Dse6NonCoreTraces
{
    private static final Logger logger = LoggerFactory.getLogger(Dse6NonCoreTraces.class);

    /** The start of every refusal of the check, naming the storage mode. */
    static String refused()
    {
        return "storage_compatibility_mode " + DatabaseDescriptor.getStorageCompatibilityMode() + " refused: ";
    }

    /** What removes the materialized views on DSE, in a refusal. */
    private static final String DROP_VIEWS = "drop the materialized views with DROP MATERIALIZED VIEW " +
                                             "<keyspace>.<view> (their base tables keep their data)";
    /** The directory DSE Search keeps its index files in, in the first data directory by default. */
    public static final String SOLR_DATA = "solr.data";
    static final String THIS_NODE = "this node (nodes/local)";
    /** This node's entry in {@code DSE_5_1}, the row of {@code system.local} DSE 5.1 wrote. */
    static final String THIS_NODE_DSE51 = "this node (system.local)";
    /** DSE's workload of a node it knows nothing about yet. */
    static final String UNKNOWN_WORKLOAD = "Unknown";

    /** The DSE features this software does not support, in the order a refusal lists them. */
    public enum Feature
    {
        WORKLOADS("DSE workloads other than Cassandra"),
        SEARCH("DSE Search"),
        GRAPH("DSE Graph"),
        ANALYTICS("DSE Analytics, DSEFS and CFS"),
        ADVANCED_REPLICATION("DSE Advanced Replication"),
        /** DSE 5.1's tiered storage and in-memory tables, whose compaction classes this software does not have */
        TIERED_AND_IN_MEMORY("DSE tiered storage and in-memory tables"),
        /** not a DSE feature: a class of Apache Cassandra 3.11 that DSE 5.1 has but this software lacks */
        REMOVED_COMPACTION("a compaction strategy this software no longer has"),
        /** not a DSE feature: the custom indexes of a class that is neither DSE Search nor loadable here */
        UNLOADABLE_INDEXES("Custom indexes of a class this software cannot load"),
        /** not a DSE feature: the materialized views, which the in-place upgrade from DSE does not support */
        MATERIALIZED_VIEWS("Materialized views"),
        /** not a feature: the DSE files the check could not read, so it cannot tell whether they hold traces */
        UNREADABLE("DSE files that cannot be read");

        final String displayName;

        Feature(String displayName)
        {
            this.displayName = displayName;
        }

        /** The name the refusal gives the feature, such as {@code DSE Search}. */
        public String displayName()
        {
            return displayName;
        }
    }

    /** Where a trace was found, which decides what removes it. */
    enum Kind
    {
        /** DSE's {@code nodes/local}, or in {@code DSE_5_1} the row of {@code system.local} DSE 5.1 wrote */
        WORKLOADS_OF_THIS_NODE(Feature.WORKLOADS),
        /** DSE's {@code nodes/local}, which cannot be read */
        UNREADABLE_NODES_LOCAL(Feature.UNREADABLE),
        /**
         * an entry of DSE's {@code nodes/peers}, or in {@code DSE_5_1} a row of {@code system.peers} DSE 5.1 wrote,
         * which the override ignores
         */
        PEER_ENTRY(Feature.WORKLOADS),
        /** DSE's {@code nodes/peers}, which cannot be read; the override ignores it too */
        UNREADABLE_NODES_PEERS(Feature.UNREADABLE),
        /**
         * a keyspace of {@link #NON_CORE_KEYSPACES}, or in {@code DSE_5_1} of {@link #DSE51_NON_CORE_KEYSPACES}, whose
         * feature is the one of the keyspace
         */
        KEYSPACE(null),
        GRAPH_KEYSPACE(Feature.GRAPH),
        SEARCH_INDEX(Feature.SEARCH),
        SOLR_DATA_DIRECTORY(Feature.SEARCH),
        UNLOADABLE_INDEX(Feature.UNLOADABLE_INDEXES),
        /** a table compacted by a DSE class of DSE 5.1's tiered storage or in-memory tables */
        TABLE_COMPACTION(Feature.TIERED_AND_IN_MEMORY),
        /** a table compacted by a class this software no longer has */
        REMOVED_COMPACTION(Feature.REMOVED_COMPACTION),
        /** the DSE state a DSE 5.1 peer gossips, read once the node has joined, then periodically */
        GOSSIPED_WORKLOADS(Feature.WORKLOADS),
        /** a materialized view of the schema, outside the system keyspaces */
        VIEW(Feature.MATERIALIZED_VIEWS);

        /** the feature of every trace of this kind, null when it depends on the trace */
        @Nullable
        final Feature feature;

        Kind(@Nullable Feature feature)
        {
            this.feature = feature;
        }

        boolean coveredByOverride()
        {
            return this == PEER_ENTRY || this == UNREADABLE_NODES_PEERS;
        }
    }

    /** The traces that are not of a DSE feature, each with a sentence of its own when they are the only ones. */
    private static final Set<Feature> NOT_DSE_FEATURES = EnumSet.of(Feature.UNLOADABLE_INDEXES,
                                                                    Feature.MATERIALIZED_VIEWS);

    /** The keyspaces of the features this software does not support; names are case-sensitive. */
    static final Map<String, Feature> NON_CORE_KEYSPACES = ImmutableMap.<String, Feature>builder()
                                                                       .put("dse_analytics", Feature.ANALYTICS)
                                                                       .put("HiveMetaStore", Feature.ANALYTICS)
                                                                       .put("dsefs", Feature.ANALYTICS)
                                                                       .put("cfs", Feature.ANALYTICS)
                                                                       .put("cfs_archive", Feature.ANALYTICS)
                                                                       .put("dse_advrep", Feature.ADVANCED_REPLICATION)
                                                                       .build();

    /**
     * The keyspaces of the features this software does not support in DSE 5.1: those of DSE 6, {@code spark_system}
     * (DSE Analytics, the recovery state of its Spark master) and {@code solr_admin}, which DSE Search creates on DSE
     * 5.1 (DSE core creates it on DSE 6, where it is no trace).
     */
    static final Map<String, Feature> DSE51_NON_CORE_KEYSPACES =
        ImmutableMap.<String, Feature>builder()
                    .putAll(NON_CORE_KEYSPACES)
                    .put("spark_system", Feature.ANALYTICS)
                    .put("solr_admin", Feature.SEARCH)
                    .build();

    /** The compaction classes of DSE 5.1's tiered storage and in-memory tables, as DSE names them in the schema. */
    static final List<String> DSE51_COMPACTION_CLASSES =
        ImmutableList.of("org.apache.cassandra.db.compaction.TieredCompactionStrategy",
                         "org.apache.cassandra.db.compaction.MemoryOnlyStrategy");

    /**
     * The compaction classes of Apache Cassandra 3.11 that DSE 5.1 has and this software no longer has, as they are
     * named in the schema.
     */
    static final List<String> DSE51_REMOVED_COMPACTION_CLASSES =
        ImmutableList.of("org.apache.cassandra.db.compaction.DateTieredCompactionStrategy");

    /** The suffix of the keyspace of {@code LocalStrategy} DSE 5.1's Graph creates for a graph. */
    static final String DSE51_GRAPH_PRIVATE_SUFFIX = "_pvt";

    /** The suffixes of the keyspaces DSE 5.1's Graph creates beside the one named after a graph. */
    static final List<String> DSE51_GRAPH_KEYSPACE_SUFFIXES = ImmutableList.of("_system", DSE51_GRAPH_PRIVATE_SUFFIX);

    /**
     * The packages of the DSE Search index classes: DSE 6's, and the one of the other DSE Search class
     * names this software lists as DSE indexes ({@code CreateIndexStatement.DSE_INDEXES}).
     */
    private static final List<String> SEARCH_INDEX_PACKAGES = ImmutableList.of("com.datastax.bdp.search.solr.",
                                                                               "com.datastax.bdp.cassandra.index.solr.");

    /** One trace. */
    static final class Trace
    {
        final Feature feature;
        final Kind kind;
        final String description;
        /** why a DSE file cannot be read, for the traces of an unreadable file */
        @Nullable
        final Throwable cause;

        Trace(Feature feature, Kind kind, String description, @Nullable Throwable cause)
        {
            this.feature = feature;
            this.kind = kind;
            this.description = description;
            this.cause = cause;
        }

        @Override
        public String toString()
        {
            return description;
        }
    }

    /** The traces found, in the order found. */
    @VisibleForTesting
    static final class Traces
    {
        final List<Trace> all = new ArrayList<>();

        /** A trace of a kind whose feature does not depend on the trace. */
        void add(Kind kind, String description)
        {
            assert kind.feature != null : kind;
            all.add(new Trace(kind.feature, kind, description, null));
        }

        void addKeyspace(Feature feature, String description)
        {
            all.add(new Trace(feature, Kind.KEYSPACE, description, null));
        }

        void addUnreadable(Kind kind, String description, Throwable cause)
        {
            assert kind == Kind.UNREADABLE_NODES_LOCAL || kind == Kind.UNREADABLE_NODES_PEERS : kind;
            all.add(new Trace(kind.feature, kind, description, cause));
        }
    }

    /**
     * What the last check in this process found, for {@code nodetool compatstatus}; null before it, after a refusal and
     * with {@code NONE}. In {@code DSE_5_1}, also what the periodic check of the gossiped workloads found.
     */
    private static volatile String status;

    /** What the last periodic check of the gossiped workloads found, in {@code DSE_5_1}; null when it found nothing. */
    private static volatile String periodicFinding;

    private Dse6NonCoreTraces()
    {
    }

    /**
     * What the last check found (no trace, and what of {@code nodes/peers}, or of DSE 5.1's {@code system.peers} in
     * {@code DSE_5_1}, it ignored; in {@code DSE_5_1} the workloads the periodic check found DSE 5.1 peers gossiping);
     * null before the check, after a refusal and with {@code NONE}.
     */
    public static String status()
    {
        String startup = status;
        String periodic = periodicFinding;
        if (periodic == null)
            return startup;
        return startup == null ? periodic : startup + "; " + periodic;
    }

    @VisibleForTesting
    public static void resetStatus()
    {
        status = null;
        periodicFinding = null;
    }

    /**
     * The DSE feature a keyspace belongs to when it is one of the keyspaces of the features this software does not
     * support (DSE Analytics, DSEFS and CFS, or Advanced Replication), as the refusal names it; null for any other
     * keyspace. Names are case-sensitive.
     */
    @Nullable
    public static String nonCoreKeyspaceFeature(String keyspace)
    {
        Feature feature = NON_CORE_KEYSPACES.get(keyspace);
        return feature == null ? null : feature.displayName;
    }

    /** Whether {@code className} is the class of a DSE Search index. */
    public static boolean isSearchIndexClass(String className)
    {
        return className != null && SEARCH_INDEX_PACKAGES.stream().anyMatch(className::startsWith);
    }

    /**
     * The refusal of an index of a DSE Search class in {@code DSE_6} or {@code DSE_5_1} mode by
     * {@code SecondaryIndexManager}, whatever {@code cassandra.index.unknown_custom_class.ignore} says: the startup
     * check refuses such a schema first, so it is only met by an index that gets past it (a schema change received
     * from a peer).
     */
    public static String searchIndexRefusal(String keyspace, String table, String index, String className)
    {
        String drop = "drop the search index there (DROP SEARCH INDEX ON " + keyspace + '.' + table + ") and upgrade " +
                      "it again";
        return refused() + "the schema contains the DSE Search index " + keyspace + '.' + table + '.' + index + " (" +
               className + "); DSE Search is not supported by this software. " +
               (DseCompat.isDse51()
                ? "Roll this node back to DSE 5.1; " + Dse6AccessControlCheck.IF_NO_OTHER_NODE + drop + "; " +
                  Dse6AccessControlCheck.OTHERWISE_REPORT
                : "Roll this node back to DSE, " + drop);
    }

    /**
     * The checks of {@code DSE_5_1} on the rows of {@code system_schema} before the schema is loaded, in their order:
     * the rows a failed {@code UNRESTRICT ROWS} leaves beside a view first
     * ({@link Dse6AccessControlCheck#verifyDse51SchemaRowsAtStartup}), since the drop of that view, which
     * {@link #verifyDse51AtStartup} asks for, fails on DSE 5.1 beside such a row; does nothing in the other modes.
     */
    public static void verifyDse51BeforeSchemaLoad() throws StartupException
    {
        Dse6AccessControlCheck.verifyDse51SchemaRowsAtStartup();
        verifyDse51AtStartup();
    }

    /**
     * Runs the check of {@code DSE_5_1} on the rows of {@code system_schema}, before the schema is loaded, and on what
     * DSE 5.1 stored in {@code system.local} and {@code system.peers}, once {@code Dse51SystemTables} has read it; does
     * nothing in the other modes.
     */
    public static void verifyDse51AtStartup() throws StartupException
    {
        if (!DatabaseDescriptor.isDse51CompatibilityMode())
            return;
        Traces traces = new Traces();
        addDse51WorkloadTraces(traces, Dse51SystemTables.stored());
        Map<String, String> keyspaces = new TreeMap<>();
        for (UntypedResultSet.Row row : schemaRows("keyspace_name, replication", SchemaKeyspaceTables.KEYSPACES))
            keyspaces.put(row.getString("keyspace_name"),
                          row.has("replication") ? row.getFrozenTextMap("replication").get("class") : null);
        addDse51KeyspaceTraces(traces, keyspaces);
        String indexColumns = "keyspace_name, table_name, index_name, kind, options";
        boolean ignoreUnknownClasses = INDEX_UNKNOWN_IGNORE.getBoolean();
        for (UntypedResultSet.Row row : schemaRows(indexColumns, SchemaKeyspaceTables.INDEXES))
        {
            String className = row.has("options")
                               ? row.getFrozenTextMap("options").get(IndexTarget.CUSTOM_INDEX_OPTION_NAME)
                               : null;
            String keyspace = row.getString("keyspace_name");
            String table = row.getString("table_name");
            String index = row.getString("index_name");
            addDse51SearchIndexTrace(traces, keyspace, table, index, className);
            if (className != null && !isSearchIndexClass(className) && row.has("kind") &&
                IndexMetadata.Kind.CUSTOM.name().equals(row.getString("kind")))
            {
                // with the aliases expanded, as SecondaryIndexManager loads it
                String expanded = IndexMetadata.expandAliases(className);
                if (unloadable(expanded, ignoreUnknownClasses))
                    traces.add(Kind.UNLOADABLE_INDEX, "index " + keyspace + '.' + table + '.' + index + " (" +
                                                      expanded + ')');
            }
        }
        String tableColumns = "keyspace_name, table_name, compaction";
        for (UntypedResultSet.Row row : schemaRows(tableColumns, SchemaKeyspaceTables.TABLES))
            addCompactionTrace(traces, "table " + row.getString("keyspace_name") + '.' + row.getString("table_name"),
                               row.has("compaction") ? row.getFrozenTextMap("compaction").get("class") : null);
        String viewColumns = "keyspace_name, view_name, base_table_name";
        for (UntypedResultSet.Row row : schemaRows(viewColumns, SchemaKeyspaceTables.VIEWS))
        {
            String keyspace = row.getString("keyspace_name");
            if (!SchemaConstants.isSystemKeyspace(keyspace))
                traces.add(Kind.VIEW, viewTrace(keyspace, row.getString("view_name"),
                                                row.has("base_table_name") ? row.getString("base_table_name") : null));
        }
        addSolrDataTraces(traces, DatabaseDescriptor.getAllDataFileLocations());
        verify(traces, STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS.getBoolean());
    }

    /** The rows of {@code columns} of the table {@code table} of {@code system_schema}, as stored. */
    private static UntypedResultSet schemaRows(String columns, String table)
    {
        return QueryProcessor.executeInternal(String.format("SELECT %s FROM %s.%s", columns,
                                                            SchemaConstants.SCHEMA_KEYSPACE_NAME, table));
    }

    /**
     * The workload traces of what DSE 5.1 stored in {@code system.local} (the entry without a peer) and
     * {@code system.peers}, as {@code Dse51SystemTables.stored()} gives them.
     */
    @VisibleForTesting
    static void addDse51WorkloadTraces(Traces traces, List<Dse51SystemTables.StoredColumns> stored)
    {
        for (Dse51SystemTables.StoredColumns columns : stored)
            addDse51WorkloadTrace(traces, columns.nodeWorkloads());
    }

    /**
     * The workload trace of one row DSE 5.1 wrote, of {@code system.local} ({@code workloads.peer} null) or of
     * {@code system.peers}; none when it records the Cassandra workload only.
     */
    private static void addDse51WorkloadTrace(Traces traces, DseNodeWorkloads workloads)
    {
        List<String> nonCore = nonCore(workloads);
        if (nonCore.isEmpty())
            return;
        if (workloads.peer == null)
            traces.add(Kind.WORKLOADS_OF_THIS_NODE, THIS_NODE_DSE51 + ": " + String.join(", ", nonCore));
        else
            traces.add(Kind.PEER_ENTRY, "peer " + workloads.peer.getHostAddress() + " (system.peers): " +
                                        String.join(", ", nonCore));
    }

    /** The trace of an index of {@code system_schema.indexes} when its class is a DSE Search class. */
    private static void addDse51SearchIndexTrace(Traces traces, String keyspace, String table, String index,
                                                 @Nullable String className)
    {
        if (isSearchIndexClass(className))
            traces.add(Kind.SEARCH_INDEX, "index " + keyspace + '.' + table + '.' + index + " (" + className + ')');
    }

    /**
     * The traces {@link #verifyDse51AtStartup} refuses, gathered offline from the files of a DSE 5.1 node by the
     * preflight tool, which reads the rows itself (from the sstables of {@code system.local}, {@code system.peers} and
     * {@code system_schema}) and passes them here one by one: the same rules, in the same order, with nothing refused
     * or logged, except the custom indexes of a class this software cannot load and the materialized views, which the
     * tool reports with its schema inspection. Not thread-safe.
     */
    public static final class Dse51Markers
    {
        private final Traces traces = new Traces();

        /** The workloads DSE 5.1 wrote in a row of {@code system.local} ({@code peer} null) or {@code system.peers}. */
        public Dse51Markers workloads(DseNodeWorkloads workloads)
        {
            addDse51WorkloadTrace(traces, workloads);
            return this;
        }

        /** Every keyspace of {@code system_schema.keyspaces}, with the class of its replication (null when absent). */
        public Dse51Markers keyspaces(Map<String, String> replicationClassByKeyspace)
        {
            addDse51KeyspaceTraces(traces, new TreeMap<>(replicationClassByKeyspace));
            return this;
        }

        /**
         * The keyspace of DSEFS that {@code dsefs_options.keyspace_name} of {@code dse.yaml} names when it is not
         * {@code dsefs}, present in the schema: a keyspace the node's start check does not know by its name, which
         * the preflight tool, reading {@code dse.yaml}, reports with the others of DSE Analytics.
         */
        public Dse51Markers dsefsKeyspace(String keyspace)
        {
            // a name the start check knows is reported by keyspaces() already
            if (!DSE51_NON_CORE_KEYSPACES.containsKey(keyspace))
                traces.addKeyspace(Feature.ANALYTICS, "keyspace " + keyspace + " (DSEFS, named in dse.yaml)");
            return this;
        }

        /** One row of {@code system_schema.indexes}, with the {@code class_name} of its options (null when absent). */
        public Dse51Markers index(String keyspace, String table, String index, @Nullable String className)
        {
            addDse51SearchIndexTrace(traces, keyspace, table, index, className);
            return this;
        }

        /** One row of {@code system_schema.tables}, with the class of its compaction (null when absent). */
        public Dse51Markers table(String keyspace, String table, @Nullable String compactionClass)
        {
            addCompactionTrace(traces, "table " + keyspace + '.' + table, compactionClass);
            return this;
        }

        /** The {@code solr.data} directories of the data directories. */
        public Dse51Markers solrData(File[] dataDirectories)
        {
            addSolrDataTraces(traces, dataDirectories);
            return this;
        }

        /**
         * The descriptions of the traces found, by feature in the order the refusal lists the features, each list in
         * the order the traces were found, such as {@code table ks.t (compaction DateTieredCompactionStrategy)}.
         */
        public Map<Feature, List<String>> byFeature()
        {
            Map<Feature, List<String>> found = new EnumMap<>(Feature.class);
            for (Trace trace : traces.all)
                found.computeIfAbsent(trace.feature, f -> new ArrayList<>()).add(trace.description);
            return found;
        }
    }

    /**
     * The keyspace traces of DSE 5.1 among {@code keyspaces}, every keyspace of the schema with its replication class:
     * those of {@link #DSE51_NON_CORE_KEYSPACES}, and the keyspaces of DSE Graph.
     */
    @VisibleForTesting
    static void addDse51KeyspaceTraces(Traces traces, Map<String, String> keyspaces)
    {
        for (Map.Entry<String, String> keyspace : keyspaces.entrySet())
        {
            String name = keyspace.getKey();
            Feature feature = DSE51_NON_CORE_KEYSPACES.get(name);
            if (feature != null)
                traces.addKeyspace(feature, "keyspace " + name);
            String graph = dse51GraphOf(name, keyspaces.keySet());
            if (graph != null)
                traces.add(Kind.GRAPH_KEYSPACE, "keyspace " + name + " (a keyspace of the graph " + graph + ')');
            else if (isDse51GraphPrivateKeyspace(name, keyspace.getValue()))
                traces.add(Kind.GRAPH_KEYSPACE, "keyspace " + name + " (LocalStrategy, as DSE Graph creates it)");
        }
    }

    /**
     * The keyspaces among {@code keyspaces} (every keyspace of the schema of a DSE 5.1 node with its replication class)
     * that {@link #addDse51KeyspaceTraces} reports as traces, sorted: the preflight tool leaves their tables to that
     * report, whose remedy drops the keyspace.
     */
    public static Set<String> dse51TracedKeyspaces(Map<String, String> keyspaces)
    {
        Set<String> traced = new TreeSet<>();
        for (Map.Entry<String, String> keyspace : keyspaces.entrySet())
        {
            String name = keyspace.getKey();
            if (DSE51_NON_CORE_KEYSPACES.containsKey(name) || dse51GraphOf(name, keyspaces.keySet()) != null ||
                isDse51GraphPrivateKeyspace(name, keyspace.getValue()))
                traced.add(name);
        }
        return traced;
    }

    /** Whether {@code keyspace} is the private keyspace of a graph of DSE 5.1: named so, on {@code LocalStrategy}. */
    private static boolean isDse51GraphPrivateKeyspace(String keyspace, @Nullable String replication)
    {
        return keyspace.endsWith(DSE51_GRAPH_PRIVATE_SUFFIX) && replication != null &&
               (replication.equals(LocalStrategy.class.getName()) ||
                replication.equals(LocalStrategy.class.getSimpleName()));
    }

    /**
     * The graph whose keyspace {@code keyspace} is when the three keyspaces DSE 5.1's Graph creates for a graph are in
     * {@code keyspaces}: {@code <graph>}, {@code <graph>_system} and {@code <graph>_pvt}; null otherwise, so that a
     * pair of user keyspaces such as {@code orders} and {@code orders_system} is no trace.
     */
    @Nullable
    private static String dse51GraphOf(String keyspace, Set<String> keyspaces)
    {
        // the keyspace named after the graph, whatever its name ends with
        if (isDse51Graph(keyspace, keyspaces))
            return keyspace;
        for (String suffix : DSE51_GRAPH_KEYSPACE_SUFFIXES)
        {
            if (keyspace.length() > suffix.length() && keyspace.endsWith(suffix))
            {
                String graph = keyspace.substring(0, keyspace.length() - suffix.length());
                if (keyspaces.contains(graph) && isDse51Graph(graph, keyspaces))
                    return graph;
            }
        }
        return null;
    }

    /** Whether {@code graph} has the two keyspaces DSE 5.1's Graph creates beside it in {@code keyspaces}. */
    private static boolean isDse51Graph(String graph, Set<String> keyspaces)
    {
        for (String suffix : DSE51_GRAPH_KEYSPACE_SUFFIXES)
        {
            if (!keyspaces.contains(graph + suffix))
                return false;
        }
        return true;
    }

    /**
     * The trace of {@code table}, a table as the refusal names it ({@code table <ks>.<name>}), when its compaction
     * class is one of {@link #DSE51_COMPACTION_CLASSES} or
     * of {@link #DSE51_REMOVED_COMPACTION_CLASSES}, by its short or its long name.
     */
    @VisibleForTesting
    static void addCompactionTrace(Traces traces, String table, @Nullable String compactionClass)
    {
        if (compactionClass == null)
            return;
        if (isOneOf(compactionClass, DSE51_COMPACTION_CLASSES))
            traces.add(Kind.TABLE_COMPACTION, table + " (compaction " + compactionClass + ')');
        else if (isOneOf(compactionClass, DSE51_REMOVED_COMPACTION_CLASSES))
            traces.add(Kind.REMOVED_COMPACTION, table + " (compaction " + compactionClass + ')');
    }

    /**
     * Whether {@code compactionClass}, the compaction class of a table of DSE 5.1, is one the start check
     * of {@code DSE_5_1} refuses as a trace ({@link #addCompactionTrace}), by its short or its long name: the preflight
     * tool reports it among the traces, not as a class it cannot load.
     */
    public static boolean isDse51CompactionTrace(@Nullable String compactionClass)
    {
        return compactionClass != null && (isOneOf(compactionClass, DSE51_COMPACTION_CLASSES) ||
                                           isOneOf(compactionClass, DSE51_REMOVED_COMPACTION_CLASSES));
    }

    /** Whether {@code compactionClass} is one of {@code classes}, by its short or its long name. */
    private static boolean isOneOf(String compactionClass, List<String> classes)
    {
        for (String className : classes)
        {
            String shortName = className.substring(className.lastIndexOf('.') + 1);
            if (compactionClass.equals(className) || compactionClass.equals(shortName))
                return true;
        }
        return false;
    }

    /**
     * The check of {@code DSE_5_1} on gossip, once the node has joined and gossip has settled: refuses the start when a
     * DSE 5.1 peer gossips a workload other than {@code Cassandra} in its DSE state ({@code Dse51GossipStates}), what
     * it runs now; the override of the entries of {@code system.peers} does not cover it. Does nothing in the other
     * modes; on success, the status of the startup check is kept.
     */
    public static void verifyDse51GossipedWorkloads() throws StartupException
    {
        if (!DatabaseDescriptor.isDse51CompatibilityMode())
            return;
        verifyGossipedWorkloads(gossipedWorkloads());
    }

    /**
     * The workloads the DSE 5.1 peers gossip in their DSE state: the peers this node sees in gossip, but itself, those
     * that left the ring (they stay in gossip for days) and those that gossip no DSE 5.1 messaging version (this
     * software publishes the Cassandra workload only), and that gossip a DSE state; a peer whose states have not
     * arrived yet is not seen, which the periodic check ({@link #recheckDse51GossipedWorkloads}) makes up for.
     */
    @VisibleForTesting
    static List<DseNodeWorkloads> gossipedWorkloads()
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        List<DseNodeWorkloads> gossiped = new ArrayList<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> e : Gossiper.instance.endpointStateMap.entrySet())
        {
            EndpointState state = e.getValue();
            if (e.getKey().equals(self) || DsePeers.hasLeftTheRing(state) || !DsePeers.gossipsDseVersion(state))
                continue;
            DseNodeWorkloads workloads = Dse51GossipStates.gossipedWorkloads(e.getKey(), state);
            if (workloads != null)
                gossiped.add(workloads);
        }
        return gossiped;
    }

    /** The traces of the workloads other than {@code Cassandra} among {@code gossiped}. */
    private static Traces gossipedWorkloadTraces(List<DseNodeWorkloads> gossiped)
    {
        Traces traces = new Traces();
        for (DseNodeWorkloads peer : gossiped)
        {
            List<String> nonCore = nonCore(peer);
            if (!nonCore.isEmpty())
                traces.add(Kind.GOSSIPED_WORKLOADS, "peer " +
                                                    (peer.peer == null ? "(no address)" : peer.peer.getHostAddress()) +
                                                    " (gossip): " + String.join(", ", nonCore));
        }
        return traces;
    }

    /**
     * The periodic check of {@code DSE_5_1}, from the status task of {@code DseUpgradeGuards}: a DSE 5.1 peer can be
     * restarted with a workload other than {@code Cassandra} after this node started, or its state reach this node
     * after the startup check. What it finds is logged at ERROR and shown by {@code nodetool compatstatus}; the node
     * keeps running (refusing to serve would not remove the workload), and refuses its next start. Does nothing in the
     * other modes.
     *
     * @return the traces found, as the refusal lists them; empty when none, or outside {@code DSE_5_1}
     */
    public static List<String> recheckDse51GossipedWorkloads()
    {
        if (!DatabaseDescriptor.isDse51CompatibilityMode())
            return List.of();
        Traces traces = gossipedWorkloadTraces(gossipedWorkloads());
        if (traces.all.isEmpty())
        {
            periodicFinding = null;
            return List.of();
        }
        String found = join(traces.all);
        periodicFinding = "found by the periodic check in gossip: " + found;
        logger.error("The periodic check found DSE 5.1 peers gossiping DSE workloads other than Cassandra, which " +
                     "this software does not support: {}; restart them as plain Cassandra nodes (dse cassandra " +
                     "without -s, -k, -c or -g): this node refuses its next start while they run them", found);
        return traces.all.stream().map(Trace::toString).collect(Collectors.toList());
    }

    /** {@link #verifyDse51GossipedWorkloads} on the workloads the DSE 5.1 peers gossip. */
    @VisibleForTesting
    static void verifyGossipedWorkloads(List<DseNodeWorkloads> gossiped) throws StartupException
    {
        Traces traces = gossipedWorkloadTraces(gossiped);
        if (!traces.all.isEmpty())
        {
            status = null;
            throw new StartupException(StartupException.ERR_WRONG_CONFIG, refusal(traces.all));
        }
        logger.info("DSE 5.1 compatibility mode: no DSE 5.1 peer gossips a DSE workload other than Cassandra ({} DSE " +
                    "5.1 peer(s) gossiping their DSE state)", gossiped.size());
    }

    /**
     * Runs the check in {@code DSE_6}; does nothing with {@code NONE} and {@code DSE_5_1}
     * ({@link #verifyDse51AtStartup}).
     */
    public static void verifyAtStartup() throws StartupException
    {
        if (!DatabaseDescriptor.isDse6CompatibilityMode())
            return;
        Traces traces = new Traces();

        DseNodeWorkloads local = null;
        try
        {
            local = Dse6UpgradeNodesPersistence.localWorkloadsInNodesDirectory();
        }
        catch (RuntimeException e)
        {
            traces.addUnreadable(Kind.UNREADABLE_NODES_LOCAL, "nodes/local (" + e + "), so the workloads of this node are unknown", e);
        }
        List<DseNodeWorkloads> peers = List.of();
        try
        {
            peers = Dse6UpgradeNodesPersistence.peerWorkloadsInNodesDirectory();
        }
        catch (RuntimeException e)
        {
            traces.addUnreadable(Kind.UNREADABLE_NODES_PEERS, "nodes/peers (" + e + "), so the workloads of the peers are unknown", e);
        }
        addWorkloadTraces(traces, local, peers);
        addKeyspaceTraces(traces, keyspacesWithGraphEngine());
        List<KeyspaceMetadata> keyspaces = Schema.instance.getKeyspaces().stream()
                                                          .map(Schema.instance::getKeyspaceMetadata)
                                                          .collect(Collectors.toList());
        addSearchIndexTraces(traces, keyspaces);
        addUnloadableIndexTraces(traces, keyspaces, INDEX_UNKNOWN_IGNORE.getBoolean());
        addViewTraces(traces, keyspaces);
        addSolrDataTraces(traces, DatabaseDescriptor.getAllDataFileLocations());
        verify(traces, STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS.getBoolean());
    }

    /** Every keyspace of {@code system_schema.keyspaces} with its {@code graph_engine}, null when not set, sorted by name. */
    private static Map<String, String> keyspacesWithGraphEngine()
    {
        Map<String, String> keyspaces = new TreeMap<>();
        String query = String.format("SELECT keyspace_name, graph_engine FROM %s.%s", SchemaConstants.SCHEMA_KEYSPACE_NAME, SchemaKeyspaceTables.KEYSPACES);
        for (UntypedResultSet.Row row : QueryProcessor.executeInternal(query))
            keyspaces.put(row.getString("keyspace_name"), row.has("graph_engine") ? row.getString("graph_engine") : null);
        return keyspaces;
    }

    /** The workload traces of this node's {@code nodes/local} (null when absent) and of the entries of {@code nodes/peers}. */
    @VisibleForTesting
    static void addWorkloadTraces(Traces traces, @Nullable DseNodeWorkloads local, List<DseNodeWorkloads> peers)
    {
        if (local != null && !nonCore(local).isEmpty())
            traces.add(Kind.WORKLOADS_OF_THIS_NODE, THIS_NODE + ": " + String.join(", ", nonCore(local)));
        for (DseNodeWorkloads peer : peers)
        {
            List<String> nonCore = nonCore(peer);
            if (!nonCore.isEmpty())
                traces.add(Kind.PEER_ENTRY, "peer " + (peer.peer == null ? "(no address)" : peer.peer.getHostAddress()) + " (nodes/peers): " + String.join(", ", nonCore));
        }
    }

    /**
     * What {@code fields} record beyond the Cassandra workload, e.g. {@code [workloads [Search, Cassandra], graph true]};
     * empty when the node ran the Cassandra workload alone, or when DSE did not know its workload ({@code Unknown}).
     */
    public static List<String> nonCore(DseNodeWorkloads fields)
    {
        List<String> found = new ArrayList<>(3);
        if (fields.workloads.stream().anyMatch(w -> !DseNodeWorkloads.CASSANDRA.equals(w) && !UNKNOWN_WORKLOAD.equals(w)))
            found.add("workloads " + fields.workloads);
        if (Boolean.TRUE.equals(fields.graph))
            found.add("graph true");
        if (fields.workload != null && !DseNodeWorkloads.CASSANDRA.equals(fields.workload) && !UNKNOWN_WORKLOAD.equals(fields.workload))
            found.add("workload " + fields.workload);
        return found;
    }

    /** The keyspace traces among {@code keyspaces}, every keyspace of the schema with its {@code graph_engine} (null when not set). */
    @VisibleForTesting
    static void addKeyspaceTraces(Traces traces, Map<String, String> keyspaces)
    {
        for (Map.Entry<String, String> keyspace : keyspaces.entrySet())
        {
            String name = keyspace.getKey();
            Feature feature = NON_CORE_KEYSPACES.get(name);
            if (feature != null)
                traces.addKeyspace(feature, "keyspace " + name);
            if (keyspace.getValue() != null)
                traces.add(Kind.GRAPH_KEYSPACE, "keyspace " + name + " (graph_engine " + keyspace.getValue() + ')');
        }
    }

    /** The indexes of a DSE Search class in the tables of {@code keyspaces}. */
    @VisibleForTesting
    static void addSearchIndexTraces(Traces traces, Iterable<KeyspaceMetadata> keyspaces)
    {
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            if (keyspace == null)
                continue;
            for (TableMetadata table : keyspace.tables)
            {
                for (IndexMetadata index : table.indexes)
                {
                    if (!index.isCustom() || index.options == null || index.options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME) == null)
                        continue;
                    String className = index.getIndexClassName();
                    if (isSearchIndexClass(className))
                        traces.add(Kind.SEARCH_INDEX, "index " + table.keyspace + '.' + table.name + '.' + index.name + " (" + className + ')');
                }
            }
        }
    }

    /**
     * The custom indexes of a class {@code SecondaryIndexManager} cannot build an index of, DSE Search ones apart (see
     * {@link #addSearchIndexTraces}); with {@code ignoreUnknownClasses}
     * ({@code cassandra.index.unknown_custom_class.ignore}) only those of a class found, since the others load as no-op
     * indexes.
     */
    @VisibleForTesting
    static void addUnloadableIndexTraces(Traces traces, Iterable<KeyspaceMetadata> keyspaces,
                                         boolean ignoreUnknownClasses)
    {
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            if (keyspace == null)
                continue;
            for (TableMetadata table : keyspace.tables)
            {
                for (IndexMetadata index : table.indexes)
                {
                    if (!index.isCustom() || index.options.get(IndexTarget.CUSTOM_INDEX_OPTION_NAME) == null)
                        continue;
                    // with the aliases expanded, as SecondaryIndexManager loads it
                    String className = index.getIndexClassName();
                    if (isSearchIndexClass(className))
                        continue;
                    if (unloadable(className, ignoreUnknownClasses))
                        traces.add(Kind.UNLOADABLE_INDEX, "index " + table.keyspace + '.' + table.name + '.' +
                                                          index.name + " (" + className + ')');
                }
            }
        }
    }

    /** The materialized views of {@code keyspaces}, those of the system keyspaces apart. */
    @VisibleForTesting
    static void addViewTraces(Traces traces, Iterable<KeyspaceMetadata> keyspaces)
    {
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            if (keyspace == null || SchemaConstants.isSystemKeyspace(keyspace.name))
                continue;
            for (ViewMetadata view : keyspace.views)
                traces.add(Kind.VIEW, viewTrace(view.keyspace(), view.name(), view.baseTableName));
        }
    }

    /**
     * How a refusal names a materialized view: its name and the one of its base table, quoted where CQL needs it;
     * {@code ?} for a base table a partial schema row does not name.
     */
    public static String viewTrace(String keyspace, String view, @Nullable String baseTable)
    {
        String quotedKeyspace = ColumnIdentifier.maybeQuote(keyspace);
        return quotedKeyspace + '.' + ColumnIdentifier.maybeQuote(view) + " (base table " + quotedKeyspace + '.' +
               (baseTable == null ? "?" : ColumnIdentifier.maybeQuote(baseTable)) + ')';
    }

    /**
     * Whether the check refuses a custom index of {@code className}, its aliases expanded and not a DSE Search class:
     * a class found that is not usable, or a class not found unless {@code ignoreUnknownClasses}.
     */
    private static boolean unloadable(String className, boolean ignoreUnknownClasses)
    {
        IndexClassLoad load = indexClassLoad(className);
        return load == IndexClassLoad.UNUSABLE || (load == IndexClassLoad.NOT_FOUND && !ignoreUnknownClasses);
    }

    /** Whether {@code SecondaryIndexManager} can build an index of a class, and if not whether it finds the class. */
    public enum IndexClassLoad
    {
        LOADABLE,
        /** loaded as a no-op index with {@code cassandra.index.unknown_custom_class.ignore} */
        NOT_FOUND,
        /** found, but not a class of an index it can build: refused whatever the properties */
        UNUSABLE
    }

    /**
     * How {@code SecondaryIndexManager} loads {@code className}: an index needs a concrete class, public in its class
     * file, with a public constructor taking the table's store and the index metadata. Checked without initializing
     * the class: the preflight tool runs it too.
     */
    public static IndexClassLoad indexClassLoad(String className)
    {
        Class<?> type;
        try
        {
            type = Class.forName(className, false, FBUtilities.class.getClassLoader());
        }
        catch (ClassNotFoundException | NoClassDefFoundError e)
        {
            return IndexClassLoad.NOT_FOUND;
        }
        catch (LinkageError e)
        {
            // a class file this JVM cannot link, compiled for a newer Java for instance
            return IndexClassLoad.UNUSABLE;
        }
        if (!Index.class.isAssignableFrom(type) || type.isInterface() || Modifier.isAbstract(type.getModifiers()))
            return IndexClassLoad.UNUSABLE;
        try
        {
            // the manager, in another package, calls the constructor by reflection, which needs a class that is
            // public in its class file
            MethodHandles.publicLookup().accessClass(type);
            type.getConstructor(ColumnFamilyStore.class, IndexMetadata.class);
            return IndexClassLoad.LOADABLE;
        }
        catch (IllegalAccessException | NoSuchMethodException | LinkageError | SecurityException e)
        {
            return IndexClassLoad.UNUSABLE;
        }
    }

    /** The {@code solr.data} directories of the data directories. */
    @VisibleForTesting
    static void addSolrDataTraces(Traces traces, File[] dataDirectories)
    {
        for (File dataDirectory : dataDirectories)
        {
            File solrData = new File(dataDirectory, SOLR_DATA);
            if (solrData.isDirectory())
                traces.add(Kind.SOLR_DATA_DIRECTORY, "directory " + solrData);
        }
    }

    /**
     * Refuses the start when {@code traces} holds a trace the override does not cover, logs what of {@code nodes/peers}
     * the override ignores, and records what was found.
     */
    @VisibleForTesting
    static void verify(Traces traces, boolean override) throws StartupException
    {
        List<Trace> ignoredEntries = new ArrayList<>();
        Trace unreadablePeers = null;
        List<Trace> refused = new ArrayList<>();
        for (Trace trace : traces.all)
        {
            if (!override || !trace.kind.coveredByOverride())
                refused.add(trace);
            else if (trace.kind == Kind.UNREADABLE_NODES_PEERS)
                unreadablePeers = trace;
            else
                ignoredEntries.add(trace);
        }

        // the override is reported on every start, also when it changes nothing
        String key = STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS.getKey();
        if (unreadablePeers != null)
            logger.warn("DSE's nodes/peers cannot be read and is left unchecked ({}=true): a DSE workload other than Cassandra recorded " +
                        "for a peer would not refuse the start of this node", key, unreadablePeers.cause);
        else if (override && ignoredEntries.isEmpty())
            logger.warn("{}=true is set: a DSE workload other than Cassandra recorded for a peer in {} would not " +
                        "refuse the start of this node (none is recorded)",
                        key, DseCompat.isDse51() ? "system.peers" : "nodes/peers");
        if (!ignoredEntries.isEmpty() && DseCompat.isDse51())
            logger.warn("The DSE workloads other than Cassandra recorded for peers in system.peers are ignored " +
                        "({}=true): {}; this node keeps the values it read at its first start in DSE_5_1 mode, and " +
                        "supports none of these workloads: remove the option unless each of these entries is stale " +
                        "(the node was since restarted as a Cassandra-only node, or has left the cluster)",
                        key, join(ignoredEntries));
        else if (!ignoredEntries.isEmpty())
            logger.warn("The DSE workloads other than Cassandra recorded for peers in nodes/peers are ignored ({}=true): {}; this " +
                        "software never rewrites nodes/peers, and supports none of these workloads: remove the option unless each of " +
                        "these entries is stale (the node was since restarted as a Cassandra-only node, or has left the cluster)",
                        key, join(ignoredEntries));

        if (!refused.isEmpty())
        {
            status = null;
            boolean unreadable = refused.stream().anyMatch(t -> t.cause != null);
            Throwable cause = refused.stream().map(t -> t.cause).filter(c -> c != null).findFirst().orElse(null);
            throw new StartupException(unreadable ? StartupException.ERR_WRONG_DISK_STATE : StartupException.ERR_WRONG_CONFIG, refusal(refused), cause);
        }

        String found = DseCompat.isDse51()
                       ? "DSE 5.1 compatibility mode: no trace of DSE Search, Graph, Analytics, DSEFS, CFS, Advanced " +
                         "Replication, tiered storage or in-memory tables found, nor a materialized view or a " +
                         "compaction strategy this software no longer has"
                       : "DSE 6 compatibility mode: no trace of DSE Search, Graph, Analytics, DSEFS, CFS or Advanced " +
                         "Replication found, nor a materialized view";
        String peersFile = DseCompat.isDse51() ? "system.peers" : "nodes/peers";
        if (unreadablePeers == null && ignoredEntries.isEmpty())
        {
            logger.info(found);
            status = "none" + (override ? " (" + key + "=true is set)" : "");
            return;
        }
        logger.info(found + " apart from what of " + peersFile + " is ignored");
        List<String> ignored = new ArrayList<>();
        if (unreadablePeers != null)
            ignored.add("nodes/peers cannot be read (" + unreadablePeers.cause + ')');
        if (!ignoredEntries.isEmpty())
            ignored.add(join(ignoredEntries));
        status = "none but " + peersFile + " ignored (" + key + "=true): " + String.join("; ", ignored);
    }

    /** The refusal: every trace per feature, what removes each on DSE, and the override of the entries of {@code nodes/peers}. */
    private static String refusal(List<Trace> refused)
    {
        Map<Feature, List<Trace>> byFeature = new EnumMap<>(Feature.class);
        Set<Kind> kinds = EnumSet.noneOf(Kind.class);
        for (Trace trace : refused)
        {
            byFeature.computeIfAbsent(trace.feature, f -> new ArrayList<>()).add(trace);
            kinds.add(trace.kind);
        }
        List<String> groups = new ArrayList<>();
        for (Map.Entry<Feature, List<Trace>> e : byFeature.entrySet())
        {
            // a compaction strategy this software no longer has is no DSE feature: a sentence of its own, below
            if (e.getKey() != Feature.REMOVED_COMPACTION)
                groups.add(e.getKey().displayName + ": " + join(e.getValue()));
        }

        boolean dse51 = DseCompat.isDse51();
        List<String> remedies = new ArrayList<>();
        if (kinds.contains(Kind.WORKLOADS_OF_THIS_NODE) && dse51)
            remedies.add("restart this node as a plain Cassandra node (dse cassandra without -s, -k, -c or -g; for a " +
                         "package install, every workload of /etc/default/dse set to 0)");
        else if (kinds.contains(Kind.WORKLOADS_OF_THIS_NODE))
            remedies.add("restart this node as a plain Cassandra node (dse cassandra without -s, -k or -g; SOLR_ENABLED, " +
                         "SPARK_ENABLED and GRAPH_ENABLED set to 0 in /etc/default/dse for a package install)");
        if (kinds.contains(Kind.PEER_ENTRY) && dse51)
            remedies.add("restart the peers listed as plain Cassandra nodes while this node runs DSE 5.1, so that " +
                         "its system.peers records their new workloads");
        else if (kinds.contains(Kind.PEER_ENTRY))
            remedies.add("restart the peers listed as plain Cassandra nodes while this node runs, so that its nodes/peers records " +
                         "their new workloads");
        if (kinds.contains(Kind.SEARCH_INDEX))
            remedies.add("drop the search indexes (DROP SEARCH INDEX ON <keyspace>.<table>)");
        if (kinds.contains(Kind.SOLR_DATA_DIRECTORY))
            remedies.add("delete the " + SOLR_DATA + " directories once no search index is left");
        if (refused.stream().anyMatch(t -> t.kind == Kind.KEYSPACE && t.feature == Feature.SEARCH))
            remedies.add("drop the keyspace solr_admin once no node runs DSE Search");
        if (byFeature.containsKey(Feature.GRAPH))
            remedies.add("migrate the data of the graph keyspaces elsewhere and drop them");
        if (byFeature.containsKey(Feature.ANALYTICS))
            remedies.add("migrate the data of the Analytics, DSEFS and CFS keyspaces elsewhere if it is needed and drop them, empty or not");
        if (byFeature.containsKey(Feature.ADVANCED_REPLICATION))
            remedies.add("stop Advanced Replication, migrate what its keyspace holds if it is needed and drop it, empty or not");
        if (kinds.contains(Kind.UNLOADABLE_INDEX))
            remedies.add("drop the indexes of a class this software cannot load (DROP INDEX <keyspace>.<index>)");
        if (kinds.contains(Kind.TABLE_COMPACTION))
            remedies.add("alter the tables listed to a compaction strategy of Apache Cassandra (ALTER TABLE ... WITH " +
                         "compaction)");
        if (kinds.contains(Kind.REMOVED_COMPACTION))
            remedies.add("alter the tables compacted by DateTieredCompactionStrategy to TimeWindowCompactionStrategy " +
                         "(ALTER TABLE ... WITH compaction = {'class': 'TimeWindowCompactionStrategy', ...})");
        if (kinds.contains(Kind.VIEW))
            remedies.add(DROP_VIEWS);

        List<String> sentences = new ArrayList<>();
        // a file that cannot be read is no trace: it only keeps the check from telling whether there is one; the custom
        // indexes this software cannot load, the materialized views and a compaction strategy it no longer has are not
        // DSE features
        Set<Feature> grouped = EnumSet.noneOf(Feature.class);
        grouped.addAll(byFeature.keySet());
        grouped.remove(Feature.REMOVED_COMPACTION);
        boolean dseFeature = grouped.stream().anyMatch(f -> f != Feature.UNREADABLE && !NOT_DSE_FEATURES.contains(f));
        List<Trace> removedCompaction = byFeature.getOrDefault(Feature.REMOVED_COMPACTION, List.of());
        String removed = "tables on " + Feature.REMOVED_COMPACTION.displayName + ": " + join(removedCompaction);
        if (groups.isEmpty())
        {
            sentences.add("found " + removed);
        }
        else
        {
            if (NOT_DSE_FEATURES.containsAll(grouped))
            {
                // one sentence per feature
                if (grouped.contains(Feature.UNLOADABLE_INDEXES))
                    sentences.add("the schema holds custom indexes of a class this software cannot load: " +
                                  join(byFeature.get(Feature.UNLOADABLE_INDEXES)));
                if (grouped.contains(Feature.MATERIALIZED_VIEWS))
                    sentences.add((sentences.isEmpty() ? "the" : "The") + " schema holds materialized views, which " +
                                  "the in-place upgrade from DSE does not support: " +
                                  join(byFeature.get(Feature.MATERIALIZED_VIEWS)));
            }
            else
                sentences.add((dseFeature ? "found traces of DSE features that this software does not support"
                                          : "cannot check for traces of DSE features that this software does not " +
                                            "support") +
                              "; only DSE core (the Cassandra workload) can be upgraded. " + String.join("; ", groups));
            if (!removedCompaction.isEmpty())
                sentences.add("Also found " + removed);
        }
        // the remedy of a compaction strategy is an ALTER, not a removal
        Set<Kind> compaction = EnumSet.of(Kind.TABLE_COMPACTION, Kind.REMOVED_COMPACTION);
        boolean alter = kinds.stream().anyMatch(compaction::contains);
        boolean onlyAlter = compaction.containsAll(kinds);
        if (!remedies.isEmpty())
        {
            String how = onlyAlter ? "alter" : alter ? "remove or alter" : "remove";
            String remove = how + " them there (" + String.join("; ", remedies) + ") and upgrade it again";
            // in DSE_5_1 a schema change on DSE 5.1 only while no other node runs this software, none in the mixed
            // phase; the restarts of nodes as plain Cassandra nodes and the deletion of solr.data are no such change
            boolean schemaChanges = kinds.contains(Kind.SEARCH_INDEX) || kinds.contains(Kind.UNLOADABLE_INDEX) ||
                                    kinds.contains(Kind.VIEW) ||
                                    kinds.contains(Kind.TABLE_COMPACTION) || kinds.contains(Kind.REMOVED_COMPACTION) ||
                                    byFeature.containsKey(Feature.GRAPH) || byFeature.containsKey(Feature.ANALYTICS) ||
                                    byFeature.containsKey(Feature.ADVANCED_REPLICATION) ||
                                    refused.stream().anyMatch(t -> t.kind == Kind.KEYSPACE &&
                                                                   t.feature == Feature.SEARCH);
            if (!dse51)
                sentences.add("Roll this node back to DSE, " + remove);
            else if (schemaChanges)
                sentences.add("Roll this node back to DSE 5.1, " + remove + "; make the schema changes among them " +
                              "only if no other node runs this software; " + Dse6AccessControlCheck.OTHERWISE_REPORT);
            else
                sentences.add("Roll this node back to DSE 5.1, " + remove);
        }
        // this node keeps what it read of DSE 5.1's system.local and system.peers in a record of the upgrade, which
        // the next start loads while the marker of the upgrade exists: the rollback keeps the marker, as for DSE 6,
        // and removes the record
        if (dse51 && (kinds.contains(Kind.WORKLOADS_OF_THIS_NODE) || kinds.contains(Kind.PEER_ENTRY)))
            sentences.add("The rollback must delete " + Dse51SystemTables.recordPath() + ", which holds what this " +
                          "node read of system.local and system.peers at its first start in DSE_5_1 mode, or the " +
                          "next start, with " + DseUpgradeMarker.path(InternodeCompatibilityMode.DSE_5_1) + " kept " +
                          "as the rollback keeps it, reads the same workloads again");
        // what removes a workload a peer gossips is on that peer, not on this node (the gossip is checked on its own)
        if (kinds.contains(Kind.GOSSIPED_WORKLOADS))
            sentences.add("Restart the DSE 5.1 peers listed from gossip as plain Cassandra nodes (dse cassandra " +
                          "without -s, -k, -c or -g), then start this node again");
        boolean localUnreadable = kinds.contains(Kind.UNREADABLE_NODES_LOCAL);
        boolean peersUnreadable = kinds.contains(Kind.UNREADABLE_NODES_PEERS);
        if (localUnreadable || peersUnreadable)
            sentences.add("Make " + (localUnreadable && peersUnreadable ? "nodes/local and nodes/peers" : localUnreadable ? "nodes/local" : "nodes/peers") +
                          " readable: the files DSE wrote in the metadata directory, left in place in the DSE 6 mode " +
                          "(restore them from the " +
                          "copy of the nodes directory made before the upgrade if they are damaged)" +
                          (peersUnreadable ? "; -D" + STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS.getKey() + "=true leaves nodes/peers unchecked" : ""));
        if (kinds.contains(Kind.PEER_ENTRY) && dse51)
            sentences.add("An entry of system.peers is stale when that node has since been restarted as a " +
                          "Cassandra-only node or has left the cluster: if every entry listed from system.peers is " +
                          "stale, start with -D" + STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS.getKey() +
                          "=true instead (it warns at every start; this node keeps the values it read at its first " +
                          "start in DSE_5_1 mode, so keep the option until the switch to storage_compatibility_mode " +
                          "UPGRADING)");
        else if (kinds.contains(Kind.PEER_ENTRY))
            sentences.add("An entry of nodes/peers is stale when that node has since been restarted as a Cassandra-only node or has left " +
                          "the cluster: if every entry listed from nodes/peers is stale, start with -D" +
                          STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEER_WORKLOADS.getKey() + "=true instead (it warns at every start; " +
                          "this software never rewrites nodes/peers, so keep the option until the switch to " +
                          "storage_compatibility_mode UPGRADING)");
        return refused() + String.join(". ", sentences);
    }

    private static String join(List<Trace> traces)
    {
        return traces.stream().map(Trace::toString).collect(Collectors.joining(", "));
    }
}
