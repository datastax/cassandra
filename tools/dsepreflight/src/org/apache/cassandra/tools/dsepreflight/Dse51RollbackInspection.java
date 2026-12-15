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
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.CommitLogReadHandler;
import org.apache.cassandra.db.commitlog.CommitLogReader;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.tools.dsepreflight.Finding.blocking;
import static org.apache.cassandra.tools.dsepreflight.Finding.info;
import static org.apache.cassandra.tools.dsepreflight.Finding.warning;
import static org.apache.cassandra.tools.dsepreflight.NodeInspector.list;
import static org.apache.cassandra.tools.dsepreflight.NodeInspector.rootCause;

/**
 * The rollback check ({@code --rollback-check}): whether a drained node of HCD 2.0 in {@code DSE_5_1} mode can go back
 * to DSE 5.1.51 with the files HCD 2.0 left, before the restore of {@code system} and {@code system_schema} from the
 * snapshot or, in place ({@code --in-place}), without it: then the snapshot is not checked, the sstables of DSE
 * 5.1.51's tables of {@code system} and {@code system_schema} must be those DSE 5.1.51 reads
 * ({@link #checkLocalSystemTables}), and the files of this software's own tables of these keyspaces are listed for
 * removal ({@link #listOwnTables}). It blocks on what DSE 5.1.51 could not start on, would lose or misread, or what the
 * check cannot tell; it lists what the rollback removes and keeps. It reads file names, hints files
 * ({@link Dse51HintsFileCheck}), commit log entries (counted, only their first table id decoded), the serialization
 * headers of sstables (read from the node's files) and, from scratch copies, {@code system.local}/
 * {@code system.peers}/{@code system.batches}/{@code system_schema.columns}/{@code system_schema.indexes}; it never
 * writes to the node's files.
 */
final class Dse51RollbackInspection
{
    /** The tables of DSE 5.1.51's {@code system_schema}; the restore takes each from the snapshot. */
    @VisibleForTesting
    static final List<String> DSE_51_SCHEMA_TABLES = List.of("keyspaces", "tables", "columns", "dropped_columns",
                                                             "triggers", "views", "types", "functions", "aggregates",
                                                             "indexes");
    /** The tables of DSE 5.1.51's {@code system}, as its {@code system_schema} defines them. */
    @VisibleForTesting
    static final Set<String> DSE_51_SYSTEM_TABLES = Set.of("IndexInfo", "available_ranges", "batches", "batchlog",
                                                           "built_views", "compaction_history", "hints", "local",
                                                           "paxos", "peer_events", "peers", "prepared_statements",
                                                           "range_xfers", "size_estimates", "sstable_activity",
                                                           "transferred_ranges", "views_builds_in_progress");
    /**
     * This software's tables of {@code system} and {@code system_schema}, which DSE 5.1.51 does not have, by name (the
     * tool does not load {@code SystemKeyspace}).
     */
    @VisibleForTesting
    static final Set<String> OWN_SYSTEM_TABLES = Set.of(SystemKeyspace.PAXOS_REPAIR_HISTORY,
                                                        SystemKeyspace.PAXOS_REPAIR_STATE, SystemKeyspace.PEERS_V2,
                                                        SystemKeyspace.PEER_EVENTS_V2,
                                                        SystemKeyspace.SSTABLE_ACTIVITY_V2,
                                                        SystemKeyspace.TABLE_ESTIMATES,
                                                        SystemKeyspace.AVAILABLE_RANGES_V2,
                                                        SystemKeyspace.TRANSFERRED_RANGES_V2,
                                                        SystemKeyspace.VIEW_BUILDS_IN_PROGRESS,
                                                        SystemKeyspace.REPAIRS, SystemKeyspace.TOP_PARTITIONS);
    /** This software's tables of {@code system_schema}, which DSE 5.1.51 does not have. */
    @VisibleForTesting
    static final Set<String> OWN_SCHEMA_TABLES = Set.of(SchemaKeyspaceTables.COLUMN_MASKS);
    /** The keyspaces whose tables DSE 5.1.51 defines in its code, and writes the definitions of to system_schema. */
    private static final List<String> LOCAL_KEYSPACES = List.of(SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                                                SchemaConstants.SCHEMA_KEYSPACE_NAME);
    private static final String SNAPSHOT_PREFIX = PaxosRollback.SNAPSHOT_PREFIX;
    /** After the type of a clustering column in descending order. */
    private static final String DESC = " DESC";
    /** DSE 5.1.51's {@code CassandraVersion.pattern}, and its pattern of an identifier */
    private static final Pattern DSE_51_VERSION = Pattern.compile("(\\d+)\\.(\\d+)(?:\\.(\\w+))?(\\-[.\\w]+)?" +
                                                                  "([.+][.\\w]+)?");
    private static final Pattern WORD = Pattern.compile("\\w+");
    private static final Pattern TRANSACTION_LOG = Pattern.compile(".*_txn_.*\\.log");
    /** An SAI component: {@code SAI+} in its name, or {@code SAI_} for version aa. */
    private static final Pattern SAI_COMPONENT = Pattern.compile(".*-SAI[+_][^-]*");
    static final Path DEFAULT_SAVED_CACHES = NodeLayout.DSE_STORAGE_DIR.resolve("saved_caches");
    /**
     * The tables of {@code system} that a start of HCD 2.0 refused after the drain writes to, so that such a start
     * does not block the rollback: the restore replaces them, or DSE 5.1 does not have them. In place, the removal of
     * the segments loses their writes since the last flush, of a refused start or of any other: DSE 5.1 writes
     * {@code system.local} again at its start and updates {@code system.peers} from gossip, and the others hold
     * statistics, estimates and prepared statements, or are tables DSE 5.1 does not have.
     */
    private static final Set<TableId> WRITTEN_BY_A_REFUSED_START = systemTables(SystemKeyspace.LOCAL,
                                                                                SystemKeyspace.LEGACY_PEERS,
                                                                                SystemKeyspace.PEERS_V2,
                                                                                SystemKeyspace.LEGACY_PEER_EVENTS,
                                                                                SystemKeyspace.PEER_EVENTS_V2,
                                                                                SystemKeyspace.TRANSFERRED_RANGES_V2,
                                                                                SystemKeyspace.AVAILABLE_RANGES_V2,
                                                                                SystemKeyspace.SSTABLE_ACTIVITY_V2,
                                                                                SystemKeyspace.COMPACTION_HISTORY,
                                                                                SystemKeyspace.LEGACY_SIZE_ESTIMATES,
                                                                                SystemKeyspace.TABLE_ESTIMATES,
                                                                                SystemKeyspace.PREPARED_STATEMENTS);

    private final NodeLayout layout;
    /** {@code --in-place}: the rollback without the restore of the snapshot */
    private final boolean inPlace;
    @Nullable
    private final String snapshot;
    /** {@code --saved-caches-dir}; null when not given */
    @Nullable
    private final File savedCachesOption;
    private final NodeReport report = new NodeReport();
    private final List<Finding> findings = report.findings;
    private final List<String> toRemove = new ArrayList<>();
    private final List<String> kept = new ArrayList<>();
    /** the host ids of this node and of the peers recorded running DSE 5.1 */
    private final Set<String> dse51Targets = new HashSet<>();

    Dse51RollbackInspection(NodeLayout layout, boolean inPlace, @Nullable String snapshot,
                            @Nullable File savedCachesOption)
    {
        assert !inPlace || snapshot == null : "no snapshot in place";
        this.layout = layout;
        this.inPlace = inPlace;
        this.snapshot = snapshot;
        this.savedCachesOption = savedCachesOption;
    }

    NodeReport inspect(String hostname)
    {
        report.kind = NodeReport.ROLLBACK_CHECK;
        report.source = NodeReport.DSE_51;
        report.node = null;
        report.softwareVersion = FBUtilities.getReleaseVersionString();
        report.generatedAt = FBUtilities.now().toString();
        report.hostname = hostname;
        report.peers = null;
        guarded("the inputs", this::recordInputs);
        guarded("the data directories", this::checkDataDirectories);
        if (inPlace)
        {
            guarded("system.local", this::checkLocalRow);
            guarded("the sstables of system and system_schema", this::checkLocalSystemTables);
            guarded("system_schema.indexes", this::checkIndexes);
            guarded("system.paxos", this::checkPaxosTtl);
            guarded("this software's own tables of system and system_schema", this::listOwnTables);
        }
        guarded("system.batches", this::checkBatches);
        if (!inPlace)
            guarded("the snapshot", this::checkSnapshot);
        guarded("the commit log directory", this::checkCommitLog);
        guarded("the hints directory", this::checkHints);
        guarded("the saved caches directory", this::listSavedCaches);
        guarded("the metadata directory", this::checkMetadataDirectory);
        report.inputs.put("to_remove", toRemove);
        report.inputs.put("kept", kept);
        // in place the list is the procedure: every path, not cut
        if (!toRemove.isEmpty())
            findings.add(info("ROLLBACK_REMOVES", "files the rollback removes before DSE 5.1 starts: " +
                                                  (inPlace ? String.join(", ", toRemove) : list(toRemove))));
        if (!kept.isEmpty())
            findings.add(info("ROLLBACK_KEEPS", "kept by the rollback: " + list(kept)));
        findings.sort(Comparator.comparing(f -> f.severity));
        report.result = report.resultOfFindings();
        return report;
    }

    /** By name, as the tool does not load {@code SystemKeyspace}. */
    private static Set<TableId> systemTables(String... tables)
    {
        Set<TableId> ids = new HashSet<>();
        for (String table : tables)
            ids.add(TableId.forSystemTable(SchemaConstants.SYSTEM_KEYSPACE_NAME, table));
        return ids;
    }

    private void guarded(String what, Runnable part)
    {
        try
        {
            part.run();
        }
        catch (RuntimeException | AssertionError | FSError e)
        {
            findings.add(blocking("INSPECTION_ERROR", "the check of " + what + " failed: " + e));
        }
    }

    private void recordInputs()
    {
        if (inPlace)
            report.inputs.put("rollback", "in place");
        report.inputs.put("dse_home", layout.dseHome == null ? null : layout.dseHome.toString());
        report.inputs.put("cassandra_yaml", layout.cassandraYaml.toString());
        List<String> data = new ArrayList<>();
        for (File directory : layout.dataDirectories)
            data.add(directory.toString());
        report.inputs.put("data_file_directories", data);
        report.inputs.put("metadata_directory", layout.metadataDirectory.toString());
        report.inputs.put("commitlog_directory", layout.commitLogDirectory.toString());
        report.inputs.put("hints_directory", layout.hintsDirectory.toString());
        report.inputs.put("saved_caches_directory", savedCachesDirectory().toString());
        String yaml = layout.unreadable.get(NodeLayout.CASSANDRA_YAML);
        if (yaml != null)
            findings.add(blocking("UNREADABLE_INPUT", NodeInspector.cannotRead(NodeLayout.CASSANDRA_YAML) + yaml +
                                                      ", so the directories are DSE's defaults or those given"));
        List<String> assumed = new ArrayList<>(layout.defaultsAssumed);
        if (savedCachesOption == null && configuredSavedCaches() == null)
            assumed.add("saved_caches_directory: " + DEFAULT_SAVED_CACHES);
        if (!assumed.isEmpty())
            findings.add(info("DEFAULTS_ASSUMED", "DSE's cassandra.yaml does not set these directories, DSE's " +
                                                  "defaults are assumed: " + list(assumed)));
    }

    private File savedCachesDirectory()
    {
        if (savedCachesOption != null)
            return savedCachesOption;
        String configured = configuredSavedCaches();
        return new File(configured == null ? DEFAULT_SAVED_CACHES : Path.of(configured));
    }

    /** The {@code saved_caches_directory} of DSE's cassandra.yaml, null when unset or empty. */
    @Nullable
    private String configuredSavedCaches()
    {
        Object configured = layout.cassandraConf.get("saved_caches_directory");
        return configured == null || configured.toString().isEmpty() ? null : configured.toString();
    }

    // ---- data directories ----

    private void checkDataDirectories()
    {
        NodeInspector.scanDataDirectories(layout.dataDirectories, true, false, findings, null);
        List<String> transactionLogs = new ArrayList<>();
        List<String> saiFiles = new ArrayList<>();
        for (File dataDirectory : layout.dataDirectories)
            for (File keyspace : listed(dataDirectory, File::isDirectory))
                for (File table : listed(keyspace, File::isDirectory))
                    scanTableFiles(table, transactionLogs, saiFiles);
        if (!transactionLogs.isEmpty())
            findings.add(blocking("TRANSACTION_LOG", "transaction logs of an operation HCD 2.0 did not finish, " +
                                                     "which DSE 5.1.51 would replay: " + list(transactionLogs)));
        if (!saiFiles.isEmpty())
            findings.add(warning("SAI_FILES", "SAI component files, which DSE 5.1.51 ignores: " + list(saiFiles)));
    }

    /** The transaction logs and SAI files of a table directory and of its index directories ({@code .<index>}). */
    private static void scanTableFiles(File directory, List<String> transactionLogs, List<String> saiFiles)
    {
        for (File file : listed(directory, f -> true))
        {
            if (file.isDirectory())
            {
                if (file.name().startsWith("."))
                    scanTableFiles(file, transactionLogs, saiFiles);
            }
            else if (TRANSACTION_LOG.matcher(file.name()).matches())
            {
                transactionLogs.add(file.toString());
            }
            else if (SAI_COMPONENT.matcher(file.name()).matches())
            {
                saiFiles.add(file.toString());
            }
        }
    }

    /** The entries of a directory accepted by {@code filter}, by name; none when it cannot be listed. */
    private static List<File> listed(File directory, Predicate<File> filter)
    {
        File[] files = directory.tryList(filter);
        if (files == null)
            return List.of();
        List<File> sorted = new ArrayList<>(List.of(files));
        sorted.sort(Comparator.comparing(File::name));
        return sorted;
    }

    // ---- the sstables of system and system_schema, in place ----

    /**
     * In place, DSE 5.1.51 starts on this {@code system.local}: it must be there (else the data directories are not
     * this node's), and its {@code release_version}, which DSE 5.1.51 parses at its start as the version it upgrades
     * from, must be one DSE 5.1.51 parses. The restore of the snapshot replaces {@code system.local}.
     */
    private void checkLocalRow()
    {
        List<NodesEntry> rows;
        try
        {
            rows = NodesEntry.readSystemTable(layout.dataDirectories, null, false);
        }
        catch (IOException | RuntimeException e)
        {
            findings.add(blocking("UNREADABLE_INPUT", "cannot read system.local of the data directories: " +
                                                      rootCause(e)));
            return;
        }
        if (rows.isEmpty())
        {
            findings.add(blocking("NODE_DATA_MISSING", "no row of system.local in " + layout.dataDirectories +
                                                       ", so they do not hold this node's data"));
            return;
        }
        String release = rows.get(0).releaseVersion;
        if (release != null && !isDse51Version(release))
            findings.add(blocking("RELEASE_VERSION", "system.local records the release version " + release +
                                                     ", which DSE 5.1.51 cannot parse at its start"));
    }

    /**
     * Whether DSE 5.1.51's {@code CassandraVersion} parses {@code version}: without a {@code -SNAPSHOT}, major, minor
     * and an optional word patch, an optional {@code -} pre-release and an optional {@code .} or {@code +} build,
     * each a dot-separated list of words (a build suffix such as {@code -<sha>} after a fourth number is neither).
     */
    @VisibleForTesting
    static boolean isDse51Version(String version)
    {
        Matcher matcher = DSE_51_VERSION.matcher(version.replaceFirst("-SNAPSHOT", ""));
        if (!matcher.matches())
            return false;
        try
        {
            Integer.parseInt(matcher.group(1));
            Integer.parseInt(matcher.group(2));
            if (matcher.group(3) != null)
                Integer.parseInt(matcher.group(3));
        }
        catch (NumberFormatException e)
        {
            return false;
        }
        for (int group = 4; group <= 5; group++)
        {
            String identifiers = matcher.group(group);
            if (identifiers == null || identifiers.isEmpty())
                continue;
            for (String identifier : identifiers.substring(1).split("\\."))
                if (!identifier.isEmpty() && !WORD.matcher(identifier).matches())
                    return false;
        }
        return true;
    }

    /**
     * A table as the rows of {@code system_schema.columns} define it: CQL types, the key ones by position, a
     * clustering column in descending order followed by {@code DESC}.
     */
    private static final class Definition
    {
        final Map<Integer, String> partitionKey = new TreeMap<>();
        final Map<Integer, String> clustering = new TreeMap<>();
        /** the other columns: neither DSE 5.1.51 nor this software defines a static column in these keyspaces */
        final Map<String, String> columns = new HashMap<>();

        void add(String column, String kind, int position, String type, String clusteringOrder)
        {
            if ("partition_key".equals(kind))
                partitionKey.put(position, type);
            else if ("clustering".equals(kind))
                clustering.put(position, "desc".equals(clusteringOrder) ? type + DESC : type);
            else
                columns.put(column, type);
        }
    }

    /** Whether {@code keyspace.table} is one of DSE 5.1.51's tables of {@link #LOCAL_KEYSPACES}. */
    private static boolean isDse51LocalTable(String keyspace, String table)
    {
        return keyspace.equals(SchemaConstants.SYSTEM_KEYSPACE_NAME) ? DSE_51_SYSTEM_TABLES.contains(table)
                                                                     : DSE_51_SCHEMA_TABLES.contains(table);
    }

    /**
     * In place, DSE 5.1.51 reads the sstables of {@code system} and {@code system_schema} as HCD 2.0 left them, and
     * refuses one whose serialization header names a column its table lacks. The tables of these keyspaces are
     * defined in DSE's code, which writes their definitions to {@code system_schema} at its start and HCD 2.0 keeps in
     * the mode: each sstable of one of DSE 5.1.51's tables must have that definition's partition key and clustering,
     * with their types and order, and no column the definition lacks, each with the definition's type. Definitions of
     * a table DSE 5.1.51 does not have mean that this software wrote its own there (outside the mode); the
     * directories of the tables DSE 5.1.51 does not have are not checked ({@link #listOwnTables}).
     */
    private void checkLocalSystemTables()
    {
        Map<String, Definition> definitions = new TreeMap<>();
        try
        {
            DseTableReader.readBig(layout.dataDirectories, SchemaConstants.SCHEMA_KEYSPACE_NAME, "columns",
                                   List.of("keyspace_name"), List.of("table_name", "column_name"), (row, cells) -> {
                String keyspace = row.getString("keyspace_name");
                if (LOCAL_KEYSPACES.contains(keyspace))
                    definitions.computeIfAbsent(keyspace + '.' + row.getString("table_name"), t -> new Definition())
                               .add(row.getString("column_name"), row.getString("kind"), row.getInt("position"),
                                    row.getString("type"), row.getString("clustering_order"));
            });
        }
        catch (IOException | RuntimeException e)
        {
            findings.add(blocking("SCHEMA_UNREADABLE", "cannot read system_schema.columns of the data directories: " +
                                                       rootCause(e)));
            return;
        }
        if (definitions.isEmpty())
        {
            findings.add(blocking("NODE_DATA_MISSING", "no definition of the tables of system and system_schema in " +
                                                       "system_schema.columns of " + layout.dataDirectories +
                                                       ", so they do not hold this node's data"));
            return;
        }
        List<String> foreign = new ArrayList<>();
        for (String table : definitions.keySet())
        {
            int dot = table.indexOf('.');
            if (!isDse51LocalTable(table.substring(0, dot), table.substring(dot + 1)))
                foreign.add(table);
        }
        if (!foreign.isEmpty())
        {
            // the sstables cannot be checked against such definitions
            findings.add(blocking("SCHEMA_DEFINITIONS", "system_schema defines tables of system and system_schema " +
                                                        "DSE 5.1.51 does not have, so its definitions of these " +
                                                        "keyspaces were written by this software: " + list(foreign)));
            return;
        }
        List<String> mismatches = new ArrayList<>();
        for (File dataDirectory : layout.dataDirectories)
            for (String keyspace : LOCAL_KEYSPACES)
                for (File tableDirectory : listed(new File(dataDirectory, keyspace), File::isDirectory))
                    checkTableHeaders(keyspace, tableDirectory, definitions, mismatches);
        if (!mismatches.isEmpty())
            findings.add(blocking("SSTABLE_HEADER", "sstables of system and system_schema whose serialization " +
                                                    "header DSE 5.1.51's definition of their table does not match: " +
                                                    list(mismatches)));
    }

    /**
     * In place, DSE 5.1.51 loads the indexes of {@code system_schema.indexes} as the node left them: an SAI index,
     * which a node started with {@code allow_ddl} does not refuse, names a class DSE 5.1.51 does not have. The restore
     * of the snapshot replaces {@code system_schema}.
     */
    private void checkIndexes()
    {
        List<String> sai = new ArrayList<>();
        try
        {
            DseTableReader.readBig(layout.dataDirectories, SchemaConstants.SCHEMA_KEYSPACE_NAME,
                                   SchemaKeyspaceTables.INDEXES, List.of("keyspace_name"),
                                   List.of("table_name", "index_name"), (row, cells) -> {
                Map<String, String> options = row.has("options")
                                              ? row.getFrozenMap("options", UTF8Type.instance, UTF8Type.instance)
                                              : Map.of();
                if (isSai(options.get("class_name")))
                    sai.add(row.getString("keyspace_name") + '.' + row.getString("table_name") + '.' +
                            row.getString("index_name"));
            });
        }
        catch (IOException | RuntimeException e)
        {
            findings.add(blocking("SCHEMA_UNREADABLE", "cannot read system_schema.indexes of the data directories: " +
                                                       rootCause(e)));
            return;
        }
        if (!sai.isEmpty())
            findings.add(blocking("SAI_INDEXES", "SAI indexes in system_schema.indexes, whose class DSE 5.1.51 does " +
                                                 "not have: " + list(sai)));
    }

    /**
     * In place, DSE 5.1.51 keeps the rows of {@code system.paxos} as the node left them and purges them only by their
     * TTL: a cell written without one ({@code paxos_state_purging} other than {@code legacy}) stays for good, and an
     * accepted proposal of a failed round could be completed on the next lightweight transaction on its key. The
     * restore of the snapshot replaces {@code system.paxos}.
     */
    private void checkPaxosTtl()
    {
        long now = FBUtilities.nowInSeconds();
        long[] rows = { 0 };
        try
        {
            DseTableReader.readBig(layout.dataDirectories, SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.PAXOS,
                                   List.of("row_key"), List.of("cf_id"), (row, cells) -> {
                for (Cell<?> cell : cells.cells())
                {
                    if (cell.isLive(now) && !cell.isExpiring())
                    {
                        rows[0]++;
                        return;
                    }
                }
            });
        }
        catch (IOException | RuntimeException e)
        {
            findings.add(blocking("PAXOS_UNREADABLE", "cannot read system.paxos of the data directories: " +
                                                      rootCause(e)));
            return;
        }
        if (rows[0] > 0)
            findings.add(blocking("PAXOS_WITHOUT_TTL", "rows of system.paxos with cells written without a TTL, which " +
                                                       "DSE 5.1.51 never purges: " + rows[0]));
    }

    /** Whether an index class names SAI: its class, by its full or simple name, or its alias. */
    private static boolean isSai(@Nullable String className)
    {
        if (className == null)
            return false;
        String simple = className.substring(className.lastIndexOf('.') + 1);
        return simple.equalsIgnoreCase("StorageAttachedIndex") || simple.equalsIgnoreCase("sai");
    }

    /** The table of a table directory ({@code <table>-<id>}), or its name when it is not one ({@code _<name>}). */
    private static String tableName(File tableDirectory)
    {
        String name = tableDirectory.name();
        int dash = name.lastIndexOf('-');
        return dash > 0 && DseTableReader.isDirectoryOf(name, name.substring(0, dash)) ? name.substring(0, dash)
                                                                                       : name;
    }

    /** Adds to {@code mismatches} each sstable of a table directory its definition does not describe. */
    private static void checkTableHeaders(String keyspace, File tableDirectory, Map<String, Definition> definitions,
                                          List<String> mismatches)
    {
        String table = tableName(tableDirectory);
        if (!isDse51LocalTable(keyspace, table))
            return;
        List<File> dataFiles;
        try
        {
            dataFiles = new ArrayList<>(DseTableReader.committedFiles(tableDirectory, DseTableReader::isFinalDataFile));
        }
        catch (RuntimeException e)
        {
            // a transaction log that cannot be read: TRANSACTION_LOG blocks on it
            File[] logs = tableDirectory.tryList(f -> TRANSACTION_LOG.matcher(f.name()).matches());
            if (logs == null || logs.length == 0)
                mismatches.add(keyspace + '.' + table + ' ' + tableDirectory.name() + " (its files cannot be listed: " +
                               rootCause(e) + ')');
            return;
        }
        Definition definition = definitions.get(keyspace + '.' + table);
        dataFiles.sort(Comparator.comparing(File::name));
        for (File dataFile : dataFiles)
        {
            String mismatch;
            if (definition == null)
            {
                mismatch = "no definition of the table in system_schema";
            }
            else
            {
                try
                {
                    Descriptor descriptor = Descriptor.fromFileWithComponent(dataFile, false).left;
                    mismatch = mismatch(StatsComponent.load(descriptor, MetadataType.HEADER).serializationHeader(),
                                        definition);
                }
                catch (IOException | RuntimeException e)
                {
                    mismatch = "its serialization header cannot be read: " + rootCause(e);
                }
            }
            if (mismatch != null)
                mismatches.add(keyspace + '.' + table + ' ' + dataFile.name() + " (" + mismatch + ')');
        }
    }

    /** What of a serialization header {@code definition} does not have, the first found; null when it has it all. */
    @Nullable
    private static String mismatch(SerializationHeader.Component header, Definition definition)
    {
        AbstractType<?> key = header.getKeyType();
        List<AbstractType<?>> keyComponents = definition.partitionKey.size() > 1 && key instanceof CompositeType
                                              ? key.subTypes() : List.of(key);
        String keyTypes = cql(keyComponents);
        String definedKey = String.join(", ", definition.partitionKey.values());
        if (!keyTypes.equals(definedKey))
            return "partition key " + keyTypes + ", where DSE 5.1.51 has " + definedKey;
        String clusteringTypes = cql(header.getClusteringTypes());
        String definedClustering = String.join(", ", definition.clustering.values());
        if (!clusteringTypes.equals(definedClustering))
            return "clustering " + (clusteringTypes.isEmpty() ? "none" : clusteringTypes) + ", where DSE 5.1.51 has " +
                   (definedClustering.isEmpty() ? "none" : definedClustering);
        String mismatch = mismatch(header.getStaticColumns(), definition.columns);
        return mismatch != null ? mismatch : mismatch(header.getRegularColumns(), definition.columns);
    }

    /** The first of {@code columns} {@code defined} does not have, or has with another type; null when none. */
    @Nullable
    private static String mismatch(Map<ByteBuffer, AbstractType<?>> columns, Map<String, String> defined)
    {
        for (Map.Entry<ByteBuffer, AbstractType<?>> column : columns.entrySet())
        {
            String name = UTF8Type.instance.getString(column.getKey());
            String type = column.getValue().asCQL3Type().toString();
            String definedType = defined.get(name);
            if (definedType == null)
                return "column " + name + ", which DSE 5.1.51 does not have";
            if (!definedType.equals(type))
                return "column " + name + " of type " + type + ", where DSE 5.1.51 has " + definedType;
        }
        return null;
    }

    /** The CQL types of {@code types}, a reversed one (a clustering column in descending order) followed by DESC. */
    private static String cql(List<AbstractType<?>> types)
    {
        List<String> cql = new ArrayList<>(types.size());
        for (AbstractType<?> type : types)
            cql.add(type.asCQL3Type() + (type instanceof ReversedType ? DESC : ""));
        return String.join(", ", cql);
    }

    /**
     * In place, the files of this software's own tables of {@code system} and {@code system_schema}
     * ({@link #OWN_SYSTEM_TABLES}, {@link #OWN_SCHEMA_TABLES}), written in the mode, which DSE 5.1.51 does not load. A
     * later upgrade of the node that found them would take them as they are, though DSE 5.1 changed its own tables
     * meanwhile: {@code peers_v2} is filled from {@code system.peers} only while empty, and the record of
     * {@code _paxos_repair_state} is rebuilt only when missing, while DSE 5.1 accepts Paxos proposals without updating
     * it. The rollback from the snapshot moves them out with the rest of these keyspaces. The directories of other
     * tables DSE 5.1.51 does not have (those of its legacy schema tables) are left as they are.
     */
    private void listOwnTables()
    {
        List<String> unlisted = new ArrayList<>();
        for (File dataDirectory : layout.dataDirectories)
        {
            for (String keyspace : LOCAL_KEYSPACES)
            {
                for (File tableDirectory : listed(new File(dataDirectory, keyspace), File::isDirectory))
                {
                    if (!(keyspace.equals(SchemaConstants.SYSTEM_KEYSPACE_NAME) ? OWN_SYSTEM_TABLES : OWN_SCHEMA_TABLES)
                         .contains(tableName(tableDirectory)))
                        continue;
                    File[] files = tableDirectory.tryList(File::isFile);
                    if (files == null)
                    {
                        unlisted.add(tableDirectory.toString());
                        continue;
                    }
                    Arrays.sort(files, Comparator.comparing(File::name));
                    for (File file : files)
                        toRemove.add(file.toString());
                }
            }
        }
        if (!unlisted.isEmpty())
            findings.add(blocking("OWN_TABLES_UNREADABLE", "cannot list the directories of this software's own " +
                                                           "tables, whose files the rollback removes: " +
                                                           list(unlisted)));
    }

    // ---- the batchlog ----

    /**
     * The batches of {@code system.batches} in the data directories: a drain does not replay the batchlog. The restore
     * of {@code system} replaces the table with the snapshot's, so a batch HCD 2.0 still holds (as coordinator, or for
     * another one) would not be replayed; in place, a batch left is one the replay before the drain did not take (or
     * one the node keeps), which the check does not hand to DSE 5.1.51.
     */
    private void checkBatches()
    {
        // counted, not kept: a batch holds its mutations
        long[] batches = { 0 };
        try
        {
            DseTableReader.readBig(layout.dataDirectories, SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.BATCHES,
                                   List.of("id"), List.of(), (row, cells) -> batches[0]++);
        }
        catch (IOException | RuntimeException e)
        {
            findings.add(blocking("BATCHES_UNREADABLE", "cannot read system.batches of the data directories: " +
                                                        rootCause(e)));
            return;
        }
        if (batches[0] > 0)
            findings.add(blocking("PENDING_BATCHES", "batches in system.batches, which the drain does not replay" +
                                                     (inPlace ? "" : " and the restore replaces") + ": " +
                                                     batches[0]));
    }

    // ---- the snapshot ----

    /**
     * The snapshot the restore takes: that of {@code --snapshot}, else the only {@code pre-hcd-*} one under a table of
     * {@code system} or {@code system_schema}, complete or not, as for {@code --paxos-rollback}; it must hold every
     * table the restore needs, with sstables of {@code system.local} and {@code system_schema.keyspaces}.
     */
    private void checkSnapshot()
    {
        List<String> required = new ArrayList<>();
        required.add(SchemaConstants.SYSTEM_KEYSPACE_NAME + '.' + SystemKeyspace.LOCAL);
        required.add(SchemaConstants.SYSTEM_KEYSPACE_NAME + '.' + SystemKeyspace.LEGACY_PEERS);
        for (String table : DSE_51_SCHEMA_TABLES)
            required.add(SchemaConstants.SCHEMA_KEYSPACE_NAME + '.' + table);
        Set<String> withData = Set.of(SchemaConstants.SYSTEM_KEYSPACE_NAME + '.' + SystemKeyspace.LOCAL,
                                      SchemaConstants.SCHEMA_KEYSPACE_NAME + ".keyspaces");
        // by tag: the required tables held, with an sstable where one is required
        Map<String, Set<String>> tablesByTag = new TreeMap<>();
        for (String keyspace : List.of(SchemaConstants.SYSTEM_KEYSPACE_NAME, SchemaConstants.SCHEMA_KEYSPACE_NAME))
            for (File dataDirectory : layout.dataDirectories)
                for (File tableDirectory : listed(new File(dataDirectory, keyspace), File::isDirectory))
                    for (File snapshotDirectory : listed(new File(tableDirectory, Directories.SNAPSHOT_SUBDIR),
                                                         File::isDirectory))
                    {
                        Set<String> tables = tablesByTag.computeIfAbsent(snapshotDirectory.name(),
                                                                         t -> new TreeSet<>());
                        for (String qualified : required)
                        {
                            if (!qualified.startsWith(keyspace + '.') ||
                                !isTableDirectory(tableDirectory, qualified.substring(keyspace.length() + 1)))
                                continue;
                            if (!withData.contains(qualified) ||
                                !listed(snapshotDirectory, f -> f.name().endsWith("-Data.db")).isEmpty())
                                tables.add(qualified);
                        }
                    }
        String restored = snapshot;
        if (restored == null)
        {
            List<String> tags = new ArrayList<>();
            for (String tag : tablesByTag.keySet())
                if (tag.startsWith(SNAPSHOT_PREFIX))
                    tags.add(tag);
            if (tags.size() != 1)
            {
                findings.add(tags.isEmpty()
                             ? blocking("SNAPSHOT_MISSING", "no " + SNAPSHOT_PREFIX + "* snapshot under system or " +
                                                            "system_schema")
                             : blocking("SNAPSHOT_AMBIGUOUS", "several " + SNAPSHOT_PREFIX + "* snapshots: " +
                                                              list(tags)));
                return;
            }
            restored = tags.get(0);
        }
        Set<String> tables = tablesByTag.getOrDefault(restored, Set.of());
        if (!tables.containsAll(required))
        {
            findings.add(blocking("SNAPSHOT_MISSING", "the snapshot " + restored + " lacks " +
                                                      missing(required, tables)));
            return;
        }
        kept.add("the snapshot " + restored + " of system and system_schema");
        findings.add(info("SNAPSHOT", "the restore of system and system_schema takes the snapshot " + restored));
    }

    private static boolean isTableDirectory(File directory, String table)
    {
        return DseTableReader.isDirectoryOf(directory.name(), table) || directory.name().equals(table);
    }

    private static String missing(List<String> required, Set<String> held)
    {
        List<String> missing = new ArrayList<>(required);
        missing.removeAll(held);
        return String.join(", ", missing);
    }

    // ---- commit log ----

    /** Counts the entries of a segment whose checksums pass, but for those {@link #writtenByARefusedStart}. */
    private static final class EntryCounter extends CommitLogReader
    {
        int entries;

        @Override
        protected void readMutation(CommitLogReadHandler handler, byte[] inputBuffer, int size,
                                    CommitLogPosition minPosition, int entryLocation, CommitLogDescriptor desc)
        {
            if (!writtenByARefusedStart(inputBuffer, size))
                entries++;
        }
    }

    /** Whether a commit log entry is a mutation of a table of {@link #WRITTEN_BY_A_REFUSED_START}, by its table id. */
    private static boolean writtenByARefusedStart(byte[] entry, int size)
    {
        try (DataInputBuffer in = new DataInputBuffer(entry, 0, size))
        {
            return in.readUnsignedVInt32() == 1 && WRITTEN_BY_A_REFUSED_START.contains(TableId.deserialize(in));
        }
        catch (IOException e)
        {
            return false;
        }
    }

    /** Records the errors of the read of a segment. */
    private static final class ReadErrors implements CommitLogReadHandler
    {
        final List<String> errors = new ArrayList<>();

        @Override
        public boolean shouldSkipSegmentOnError(CommitLogReadException exception)
        {
            errors.add(exception.getMessage());
            return true;
        }

        @Override
        public void handleUnrecoverableError(CommitLogReadException exception)
        {
            errors.add(exception.getMessage());
        }

        @Override
        public void handleMutation(Mutation m, int size, int entryLocation, CommitLogDescriptor desc)
        {
            throw new AssertionError("no mutation is decoded");
        }

        @Override
        public void handleInvalidMutation(TableId id)
        {
            throw new AssertionError("no mutation is decoded");
        }
    }

    /** The entries of a commit log segment, read to its end; the errors of the read go to {@code errors}. */
    static int countEntries(File segment, List<String> errors)
    {
        EntryCounter counter = new EntryCounter();
        ReadErrors handler = new ReadErrors();
        try
        {
            counter.readCommitLogSegment(handler, segment, CommitLogPosition.NONE, CommitLogReader.ALL_MUTATIONS,
                                         false);
        }
        catch (IOException | RuntimeException e)
        {
            handler.errors.add(rootCause(e));
        }
        errors.addAll(handler.errors);
        return counter.entries;
    }

    private void checkCommitLog()
    {
        File directory = layout.commitLogDirectory;
        if (!directory.isDirectory())
        {
            // HCD 2.0 always has one: this is not its commitlog_directory
            findings.add(blocking("COMMITLOG_DIRECTORY_MISSING", "no commit log directory at " + directory));
            return;
        }
        File[] files = directory.tryList(File::isFile);
        if (files == null)
        {
            findings.add(blocking("COMMITLOG_UNREADABLE", "cannot list the commit log directory " + directory));
            return;
        }
        List<File> segments = new ArrayList<>(List.of(files));
        segments.sort(Comparator.comparing(File::name));
        List<String> withMutations = new ArrayList<>();
        List<String> unreadable = new ArrayList<>();
        for (File segment : segments)
        {
            Matcher matcher = NodeInspector.COMMITLOG_FILE.matcher(segment.name());
            if (!matcher.matches())
                continue;
            // DSE 5.1 replays its own segments, which a start refused before the replay leaves
            if (matcher.group(1).equals(Integer.toString(CommitLogDescriptor.VERSION_30)))
            {
                kept.add(segment.toString());
                continue;
            }
            toRemove.add(segment.toString());
            List<String> errors = new ArrayList<>();
            int entries = countEntries(segment, errors);
            if (entries > 0)
                withMutations.add(segment.name() + " (" + entries + ')');
            if (!errors.isEmpty())
                unreadable.add(segment.name() + " (" + errors.get(0) + ')');
        }
        // a drain leaves no mutation in the commit log, which the rollback removes
        if (!withMutations.isEmpty())
        {
            String lost = inPlace ? "the rollback would lose" : "the restore does not replace";
            findings.add(blocking("COMMITLOG_UNFLUSHED", "commit log segments holding mutations " + lost +
                                                         " (count), so the node was not drained after they were " +
                                                         "written: " + list(withMutations)));
        }
        if (!unreadable.isEmpty())
            findings.add(blocking("COMMITLOG_UNREADABLE", "commit log segments that cannot be read to their end: " +
                                                          list(unreadable)));
    }

    // ---- hints ----

    private void checkHints()
    {
        File directory = layout.hintsDirectory;
        if (!directory.isDirectory())
        {
            // HCD 2.0 always has one: this is not its hints_directory
            findings.add(blocking("HINTS_DIRECTORY_MISSING", "no hints directory at " + directory));
            return;
        }
        File[] files = directory.tryList(File::isFile);
        if (files == null)
        {
            findings.add(blocking("HINTS_UNREADABLE", "cannot list the hints directory " + directory));
            return;
        }
        List<File> sorted = new ArrayList<>(List.of(files));
        sorted.sort(Comparator.comparing(File::name));
        List<String> otherVersions = new ArrayList<>();
        List<String> unreadableDescriptors = new ArrayList<>();
        List<String> damaged = new ArrayList<>();
        List<String> unverified = new ArrayList<>();
        List<String> truncated = new ArrayList<>();
        Map<String, List<String>> byHostId = new TreeMap<>();
        for (File file : sorted)
        {
            Matcher matcher = NodeInspector.HINTS_FILE.matcher(file.name());
            if (!matcher.matches())
                continue;
            if (!matcher.group(3).isEmpty() || !NodeInspector.DSE51_HINTS_VERSION.equals(matcher.group(4)))
            {
                otherVersions.add(file.name() + " (version " + matcher.group(3) + matcher.group(4) + " by its name)");
                continue;
            }
            NodeInspector.HintsFileHeader header;
            try
            {
                header = NodeInspector.hintsFileHeader(file.toPath());
            }
            catch (IOException | RuntimeException e)
            {
                unreadableDescriptors.add(file.name() + " (" + rootCause(e) + ')');
                continue;
            }
            if (header == null)
            {
                unreadableDescriptors.add(file.name() + " (empty)");
                continue;
            }
            if (!NodeInspector.DSE51_HINTS_VERSION.equals(Integer.toString(header.version)))
            {
                otherVersions.add(file.name() + " (version " + header.version + " by its descriptor)");
                continue;
            }
            Dse51HintsFileCheck.Outcome outcome;
            try
            {
                outcome = Dse51HintsFileCheck.check(file.toPath());
            }
            catch (IOException | RuntimeException | LinkageError e)
            {
                unverified.add(file.name() + " (" + rootCause(e) + ')');
                continue;
            }
            if (outcome.damaged != null)
            {
                damaged.add(file.name() + " (" + outcome.damaged + ')');
                continue;
            }
            if (outcome.unverified != null)
            {
                unverified.add(file.name() + " (" + outcome.unverified + ')');
                continue;
            }
            if (outcome.truncated != null)
                truncated.add(file.name() + " (" + outcome.truncated + ')');
            // DSE 5.1 dispatches a file to the host its descriptor names
            byHostId.computeIfAbsent(header.hostId.toString(), h -> new ArrayList<>()).add(file.name());
        }
        if (!unreadableDescriptors.isEmpty())
            findings.add(blocking("HINTS_DESCRIPTOR_UNREADABLE", "hints files whose descriptor is empty or cannot " +
                                                                 "be read: " + list(unreadableDescriptors)));
        if (!otherVersions.isEmpty())
            findings.add(blocking("HINTS_VERSION", "hints files of a version DSE 5.1.51 never delivers: " +
                                                   list(otherVersions)));
        if (!damaged.isEmpty())
            findings.add(blocking("HINTS_DAMAGED", "hints files of version 1 DSE 5.1.51 would set aside as corrupt " +
                                                   "or never deliver: " + list(damaged)));
        if (!unverified.isEmpty())
            findings.add(blocking("HINTS_UNVERIFIED", "hints files of version 1 this check cannot read to their " +
                                                      "end: " + list(unverified)));
        if (!truncated.isEmpty())
            findings.add(warning("HINTS_TRUNCATED", "hints files of version 1 of which DSE 5.1.51 drops some " +
                                                    "hints: " + list(truncated)));
        if (!byHostId.isEmpty())
            listHints(directory, byHostId);
    }

    /** Lists the version-1 hints files by target, all kept, and warns about those DSE 5.1.51 does not deliver. */
    private void listHints(File directory, Map<String, List<String>> byHostId)
    {
        Map<String, String> targets = targets();
        List<String> items = new ArrayList<>();
        List<String> forHcd = new ArrayList<>();
        List<String> unknown = new ArrayList<>();
        for (Map.Entry<String, List<String>> entry : byHostId.entrySet())
        {
            String target = targets == null ? null : targets.get(entry.getKey());
            String item = entry.getKey() + " (" + (target != null ? target : targets == null ? "not checked"
                                                                                               : "unknown") +
                          "): " + entry.getValue().size() + " file(s)";
            items.add(item);
            if (targets != null && target == null)
                unknown.add(item);
            else if (target != null && !dse51Targets.contains(entry.getKey()))
                forHcd.add(item);
            for (String name : entry.getValue())
            {
                String base = name.substring(0, name.length() - ".hints".length());
                for (String file : List.of(name, base + ".crc32", base + "-Statistics.hints"))
                    if (new File(directory, file).exists())
                        kept.add(new File(directory, file).toString());
            }
        }
        findings.add(info("HINTS", "hints files of version " + NodeInspector.DSE51_HINTS_VERSION + ", kept: " +
                                   list(items)));
        // DSE 5.1.51 delivers only to a peer that gossips its own schema version, which HCD 2.0 does not
        if (!forHcd.isEmpty())
            findings.add(warning("HINTS_FOR_HCD", "hints files for targets system.peers does not show running " +
                                                  "DSE 5.1, which DSE 5.1.51 does not deliver to: " + list(forHcd)));
        if (!unknown.isEmpty())
            findings.add(warning("HINTS_FOR_UNKNOWN_TARGET", "hints files for host ids in neither system.local nor " +
                                                             "system.peers, which DSE 5.1.51 never delivers nor " +
                                                             "removes: " + list(unknown)));
    }

    /**
     * What the node's {@code system.local} and {@code system.peers} say of each host id, null when unread; adds this
     * node and the peers recorded running DSE 5.1 to {@link #dse51Targets}.
     */
    @Nullable
    private Map<String, String> targets()
    {
        Map<String, String> targets = new HashMap<>();
        try
        {
            for (NodesEntry peer : NodesEntry.readSystemTable(layout.dataDirectories, null, true))
            {
                if (peer.hostId == null)
                    continue;
                InetAddress address = peer.address();
                CassandraVersion release = NodeInspector.parse(peer.releaseVersion);
                if (release != null && NodeInspector.isDse51Release(release))
                    dse51Targets.add(peer.hostId.toString());
                targets.put(peer.hostId.toString(), (address == null ? "no address" : address.getHostAddress()) +
                                                    ", release " + (release == null ? "not recorded" : release));
            }
            for (NodesEntry local : NodesEntry.readSystemTable(layout.dataDirectories, null, false))
            {
                if (local.hostId == null)
                    continue;
                dse51Targets.add(local.hostId.toString());
                targets.put(local.hostId.toString(), "this node");
            }
            return targets;
        }
        catch (IOException | RuntimeException e)
        {
            findings.add(warning("HINTS_TARGETS_UNKNOWN", "cannot read system.local and system.peers of the data " +
                                                          "directories: " + rootCause(e)));
            return null;
        }
    }

    // ---- saved caches ----

    private void listSavedCaches()
    {
        File directory = savedCachesDirectory();
        if (!directory.isDirectory())
        {
            // DSE's own directory may never have been created
            if (savedCachesOption != null)
                findings.add(warning("SAVED_CACHES_DIRECTORY_MISSING", "no saved caches directory at " + directory));
            return;
        }
        File[] files = directory.tryList(File::isFile);
        if (files == null)
        {
            findings.add(warning("SAVED_CACHES_UNREADABLE", "cannot list the saved caches directory " + directory));
            return;
        }
        List<File> sorted = new ArrayList<>(List.of(files));
        sorted.sort(Comparator.comparing(File::name));
        for (File file : sorted)
            toRemove.add(file.toString());
    }

    // ---- metadata directory ----

    /**
     * The upgrade marker, which HCD 2.0 writes at its first start in the mode and the rollback keeps, as it keeps the
     * file that owes the fill of the grants of DSE 5.1 into the reverse index.
     */
    private void checkMetadataDirectory()
    {
        File directory = layout.metadataDirectory;
        if (!directory.isDirectory())
        {
            findings.add(blocking("MARKER_NOT_FOUND", "the metadata directory " + directory + " does not exist"));
            return;
        }
        // by the names listed, so that a directory that can be listed but not searched hides nothing
        File[] files = directory.tryList(f -> f.name().equals(DseUpgradeMarker.FILE_NAME) ||
                                              f.name().equals(CassandraAuthorizer.RESOURCE_INDEX_FILL_OWED));
        if (files == null)
        {
            findings.add(blocking("METADATA_UNREADABLE", "cannot list the metadata directory " + directory));
            return;
        }
        File marker = null;
        File fillOwed = null;
        for (File file : files)
        {
            if (file.name().equals(DseUpgradeMarker.FILE_NAME))
                marker = file;
            else
                fillOwed = file;
        }
        if (marker == null)
        {
            findings.add(blocking("MARKER_NOT_FOUND", "no " + DseUpgradeMarker.FILE_NAME + " in the metadata " +
                                                      "directory " + directory));
        }
        else
        {
            kept.add(marker.toString());
            findings.add(info("MIXED_PHASE_MARKER", "the upgrade marker " + marker + ", kept by the rollback"));
        }
        if (fillOwed != null)
            kept.add(fillOwed.toString());
    }
}
