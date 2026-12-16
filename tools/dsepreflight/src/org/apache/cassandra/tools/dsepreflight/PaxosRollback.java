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
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.CQL3Type;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Terms;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.ReplicationFactor;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CQLTypeParser;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.schema.Types;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.tools.dsepreflight.PaxosRollbackReport.Action;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

/**
 * The Paxos rollback mode of {@code dsepreflight} ({@code --paxos-rollback}): run on a node to roll back to DSE after
 * the drain of HCD 2.0 and before the restore of {@code system}, DSE not started. It lists the partitions with an open
 * Paxos round in the {@code system.paxos} sstables of the data directories and of the {@code pre-hcd-<timestamp>}
 * snapshot, each sstable read on its own, and writes the serial reads that complete those rounds through another node.
 * A row is open when its proposal ballot is live and later than its commit, or its commit expires first within
 * {@link #COMMIT_EXPIRY_MARGIN_SECONDS}. It also lists the partitions whose commit in the data directories the snapshot
 * does not hold, or holds at an earlier ballot: the restore drops it, and Paxos v1 replays a proposal another replica
 * accepted before that commit unless a replica of the prepare quorum reports a later one. Read-only on the node: DSE 6
 * trie sstables are opened in place, DSE 5.1 big ones ({@link Options#dse51}) from scratch copies, and the data centers
 * of DSE 5.1 come from the snapshot.
 * <p>
 * Paxos counts the replicas that exist, so a replication factor above the nodes of the nodes files (the system tables
 * of the snapshot for DSE 5.1) counts as those nodes. Where no quorum can be formed without this node (2 replicas) the
 * read runs through this node once DSE runs on it, before another replica is rolled back. A serial read commits a
 * proposal it replays and reads the data at {@code QUORUM} ({@code LOCAL_QUORUM}) of the schema's factor, so no read
 * is listed where that quorum is above the replicas the read can reach.
 */
final class PaxosRollback
{
    static final String SNAPSHOT_PREFIX = "pre-hcd-";
    static final String SERIAL = "SERIAL";
    static final String LOCAL_SERIAL = "LOCAL_SERIAL";
    private static final String DATA_DIRECTORY = "data directory";
    private static final String HCD = "HCD 2.0";
    private static final String DSE = "DSE";
    private static final String DSE_51 = NodeReport.DSE_51;
    private static final String NODES_FILES = "the nodes files";
    private static final String SNAPSHOT_SYSTEM_TABLES = "the system tables of the snapshot";
    /** The end of a problem with the nodes files. */
    private static final String DATA_CENTERS_UNKNOWN = ": the data centers are unknown";
    /** The key of {@code --serial-consistency} for every keyspace not named. */
    private static final String ALL_KEYSPACES = "*";
    private static final List<String> PAXOS_KEY = List.of("row_key");
    private static final List<String> PAXOS_CLUSTERING = List.of("cf_id");
    private static final String SIMPLE_STRATEGY = "SimpleStrategy";
    private static final String NETWORK_TOPOLOGY_STRATEGY = "NetworkTopologyStrategy";
    private static final String LOCAL_STRATEGY = "LocalStrategy";
    private static final String EVERYWHERE_STRATEGY = "EverywhereStrategy";
    /** What the reads cannot protect, in the output and the header of each cqlsh file. */
    private static final String QUORUM_CAVEAT = "-- The reads protect the commits this node holds alone only if " +
                                                "they were made at QUORUM or LOCAL_QUORUM: a commit at ONE or ANY " +
                                                "may exist on this node only.\n";
    /**
     * What the reads assume when the nodes files do not give the node counts ({@code singleDataCenter} null), in the
     * output and the header of each cqlsh file with reads.
     */
    private static final String NODE_COUNTS_UNKNOWN = "-- The nodes files do not tell how many nodes each data " +
                                                      "center has: the reads take each replication factor as the " +
                                                      "replicas they can reach, so a factor above the nodes is not " +
                                                      "detected.\n";
    /** The most partitions printed one by one; more are counted by table. */
    static final int PRINTED_PARTITIONS = 1000;
    /** The most reads whose cqlsh input is printed when {@code --cql} is not given. */
    static final int PRINTED_READS = 1000;
    /** How long after the run a commit must stay live to be counted on: DSE may start that much later. */
    static final long COMMIT_EXPIRY_MARGIN_SECONDS = TimeUnit.DAYS.toSeconds(1);

    /** A wrong use of the mode, or a required input missing: exit code {@link DsePreflight#EXIT_ERROR}. */
    static final class UsageException extends Exception
    {
        UsageException(String message)
        {
            super(message);
        }
    }

    /** What the operator gave on the command line, and the layout of the node. */
    static final class Options
    {
        /** whether the node goes back to DSE 5.1 rather than to DSE 6 */
        boolean dse51;
        List<File> dataDirectories = new ArrayList<>();
        File metadataDirectory;
        /** the data center of DSE's {@code cassandra-rackdc.properties}, the last source of it */
        @Nullable
        String rackdcDataCenter;
        @Nullable
        String snapshot;
        @Nullable
        String dataCenter;
        /** the serial consistency by keyspace, {@link #ALL_KEYSPACES} for every keyspace not named */
        Map<String, String> serialConsistencies = new TreeMap<>();
        /** the directories taken from DSE's defaults because DSE's {@code cassandra.yaml} does not set them */
        List<String> defaultsAssumed = new ArrayList<>();
        /** why DSE's {@code cassandra.yaml} cannot be read; null when it was */
        @Nullable
        String cassandraYamlUnreadable;
        /** why DSE's {@code cassandra-rackdc.properties} cannot be read; null when it was */
        @Nullable
        String rackdcUnreadable;
        String hostname;
        String softwareVersion;
        String generatedAt;
    }

    /** A directory of {@code system.paxos} sstables, and what it is. */
    private static final class Source
    {
        final String label;
        final File directory;
        /** the snapshot the rollback restores */
        final boolean snapshot;
        /** what the scan of the directory found, reported in the order of the sources */
        final PaxosRollbackReport.Directory scanned = new PaxosRollbackReport.Directory();
        final List<PaxosRollbackReport.SSTable> sstables = new ArrayList<>();

        Source(String label, File directory, boolean snapshot)
        {
            this.label = label;
            this.directory = directory;
            this.snapshot = snapshot;
        }
    }

    /** A partition key column of a table. */
    private static final class KeyColumn
    {
        final String name;
        final AbstractType<?> type;

        KeyColumn(String name, AbstractType<?> type)
        {
            this.name = name;
            this.type = type;
        }
    }

    /** A table of the schema, by id. */
    private static final class Table
    {
        final String keyspace;
        final String name;
        /** the partition key columns in order; empty when {@link #problem} is set */
        final List<KeyColumn> partitionKey;
        @Nullable
        final String problem;

        Table(String keyspace, String name, List<KeyColumn> partitionKey, @Nullable String problem)
        {
            this.keyspace = keyspace;
            this.name = name;
            this.partitionKey = partitionKey;
            this.problem = problem;
        }
    }

    /** The replication of a keyspace, as far as the tool can tell. */
    private static final class Replication
    {
        final String description;
        /** the number of replicas of each partition; null when unknown, with {@link #unknown} */
        @Nullable
        final Integer total;
        /** the number of replicas in this node's data center; null when unknown, with {@link #unknown} */
        @Nullable
        final Integer local;
        /** the replication factor of the schema, which QUORUM counts from; null when {@link #total} is */
        @Nullable
        final Integer totalFactor;
        /** the factor LOCAL_QUORUM counts from: the schema's in this node's data center; null when {@link #local} is */
        @Nullable
        final Integer localFactor;
        /**
         * whether the keyspace uses DSE's {@code EverywhereStrategy}, whose LOCAL_QUORUM counts every replica of the
         * keyspace on this software and on DSE 5.1, which treat it as any strategy but
         * {@code NetworkTopologyStrategy}, and those of the data center on DSE 6
         */
        final boolean everywhere;
        /** why {@link #total} or {@link #local} is unknown */
        @Nullable
        final String unknown;
        /** whether the schema places every replica in this node's data center: then SERIAL and LOCAL_SERIAL agree */
        final boolean localOnly;
        /** a keyspace whose data never leaves a node ({@code LocalStrategy}) */
        final boolean nodeLocal;

        Replication(String description, @Nullable Integer total, @Nullable Integer local,
                    @Nullable Integer totalFactor, @Nullable Integer localFactor, @Nullable String unknown,
                    boolean localOnly, boolean nodeLocal)
        {
            this(description, total, local, totalFactor, localFactor, false, unknown, localOnly, nodeLocal);
        }

        Replication(String description, @Nullable Integer total, @Nullable Integer local,
                    @Nullable Integer totalFactor, @Nullable Integer localFactor, boolean everywhere,
                    @Nullable String unknown, boolean localOnly, boolean nodeLocal)
        {
            this.description = description;
            this.total = total;
            this.local = local;
            this.totalFactor = totalFactor;
            this.localFactor = localFactor;
            this.everywhere = everywhere;
            this.unknown = unknown;
            this.localOnly = localOnly;
            this.nodeLocal = nodeLocal;
        }
    }

    private final Options options;
    private final PaxosRollbackReport report = new PaxosRollbackReport();
    private final Map<String, Map<String, String>> keyspaces = new HashMap<>();
    private final Map<UUID, Table> tables = new HashMap<>();
    /** the partitions with a row listed, by cf_id then row_key in hex */
    private final Map<String, PaxosRollbackReport.Partition> partitions = new TreeMap<>();
    /**
     * The latest ballot of a commit of each partition (keyed as {@link #partitions}) in the {@code system.paxos}
     * sstables of the snapshot that could be read whole; a commit whose ballot is not a time UUID is left out.
     */
    private final Map<String, TimeUUID> snapshotCommits = new HashMap<>();
    /** the number of nodes in each data center by {@link #nodesSource}; null when they cannot tell */
    @Nullable
    private Map<String, Integer> nodesByDataCenter;
    /** the time of the run, in seconds: the expiry of a commit is compared with it */
    private final long nowInSeconds = FBUtilities.nowInSeconds();
    /** what tells the data centers of the cluster */
    private final String nodesSource;

    PaxosRollback(Options options)
    {
        this.options = options;
        this.nodesSource = nodesSource(options.dse51);
    }

    private static String nodesSource(boolean dse51)
    {
        return dse51 ? SNAPSHOT_SYSTEM_TABLES : NODES_FILES;
    }

    /**
     * Reads the node and builds the report.
     *
     * @throws UsageException when the snapshot or every schema is missing, or {@code system} looks restored
     */
    PaxosRollbackReport run() throws UsageException
    {
        report.softwareVersion = options.softwareVersion;
        report.generatedAt = options.generatedAt;
        report.hostname = options.hostname;
        report.rollbackTo = options.dse51 ? DSE_51 : null;
        for (File dataDirectory : options.dataDirectories)
            report.dataDirectories.add(dataDirectory.toString());
        report.defaultsAssumed.addAll(options.defaultsAssumed);
        report.validUntil = Instant.ofEpochSecond(nowInSeconds + COMMIT_EXPIRY_MARGIN_SECONDS).toString();
        if (options.cassandraYamlUnreadable != null)
        {
            List<String> directories = new ArrayList<>();
            for (String assumed : options.defaultsAssumed)
                if (assumed.startsWith("data_file_directories:") || assumed.startsWith("metadata_directory:"))
                    directories.add(assumed);
            if (!directories.isEmpty())
                report.problems.add("cannot read cassandra.yaml " + options.cassandraYamlUnreadable +
                                    ": DSE's defaults are assumed (" + String.join(", ", directories) +
                                    ")");
        }
        String snapshot = snapshot();
        checkNotRestored(snapshot);
        report.snapshot = snapshot;
        if (options.dse51)
            readDse51DataCenters(snapshot);
        else
            readDataCenters();
        readSchema(snapshot);
        checkDataCenter();
        checkSerialConsistencies();
        List<Source> sources = sources(snapshot);
        // the snapshot first, so that its commits are known when the data directories are read
        List<Source> scanOrder = new ArrayList<>(sources);
        scanOrder.sort(Comparator.comparing(source -> !source.snapshot));
        for (Source source : scanOrder)
            scan(source);
        for (Source source : sources)
        {
            report.directories.add(source.scanned);
            report.sstables.addAll(source.sstables);
        }
        boolean attention = !report.problems.isEmpty();
        for (PaxosRollbackReport.Partition partition : partitions.values())
        {
            plan(partition);
            report.partitions.add(partition);
            attention |= partition.needsAttention();
        }
        report.partitions.sort(Comparator.comparing((PaxosRollbackReport.Partition p) -> p.keyspace == null ? ""
                                                                                                           : p.keyspace)
                                         .thenComparing(p -> p.table == null ? "" : p.table)
                                         .thenComparing(p -> p.cfId)
                                         .thenComparing(p -> p.rowKey));
        boolean reads = !readAt(report, SERIAL).isEmpty() || !readAt(report, LOCAL_SERIAL).isEmpty() ||
                        !readAfterStart(report, SERIAL).isEmpty() || !readAfterStart(report, LOCAL_SERIAL).isEmpty();
        report.result = attention ? PaxosRollbackReport.NEEDS_ATTENTION
                                  : report.partitions.isEmpty() ? PaxosRollbackReport.NOTHING_TO_READ
                                  : reads ? PaxosRollbackReport.READS_LISTED : PaxosRollbackReport.NO_READ_NEEDED;
        return report;
    }

    // ---- inputs ----

    /** The tag of the snapshot to read: the one given, else the only {@code pre-hcd-*} snapshot of the node. */
    private String snapshot() throws UsageException
    {
        String given = options.snapshot;
        String notATag = notASnapshotTag(given);
        if (notATag != null)
            throw new UsageException(notATag);
        Set<String> tags = new TreeSet<>();
        for (File dataDirectory : options.dataDirectories)
            for (String keyspace : List.of(SchemaConstants.SYSTEM_KEYSPACE_NAME, SchemaConstants.SCHEMA_KEYSPACE_NAME))
                for (File tableDirectory : tableDirectories(new File(dataDirectory, keyspace)))
                    for (File snapshotDirectory : list(new File(tableDirectory, Directories.SNAPSHOT_SUBDIR),
                                                       File::isDirectory))
                        if (given != null ? snapshotDirectory.name().equals(given)
                                          : snapshotDirectory.name().startsWith(SNAPSHOT_PREFIX))
                            tags.add(snapshotDirectory.name());
        if (given != null)
        {
            if (tags.isEmpty())
                throw new UsageException("no snapshot " + given + " of the system or system_schema tables in the " +
                                         "data directories " + options.dataDirectories);
            return given;
        }
        if (tags.isEmpty())
            throw new UsageException("no " + SNAPSHOT_PREFIX + "<timestamp> snapshot of the system or system_schema " +
                                     "tables in the data directories " + options.dataDirectories +
                                     ": pass --snapshot <tag>, or --data-dir");
        if (tags.size() > 1)
            throw new UsageException("several " + SNAPSHOT_PREFIX + "<timestamp> snapshots in the data directories: " +
                                     String.join(", ", tags) + "; pass --snapshot <tag>");
        return tags.iterator().next();
    }

    /** Why a value of {@code --snapshot} is not the tag of a snapshot; null when it is one, or none is given. */
    @Nullable
    static String notASnapshotTag(@Nullable String snapshot)
    {
        if (snapshot != null && (snapshot.isEmpty() || snapshot.equals(".") || snapshot.equals("..") ||
                                 snapshot.contains("/")))
            return "--snapshot takes the tag of a snapshot, not a path: " + snapshot;
        return null;
    }

    /**
     * Refuses a run after a complete restore of {@code system}: HCD 2.0 always leaves {@code system} sstables the
     * snapshot does not have, and the restore puts back those of the snapshot only. A partial restore is not seen.
     */
    private void checkNotRestored(String snapshot) throws UsageException
    {
        for (File dataDirectory : options.dataDirectories)
        {
            for (File tableDirectory : tableDirectories(new File(dataDirectory, SchemaConstants.SYSTEM_KEYSPACE_NAME)))
            {
                File snapshotDirectory = new File(new File(tableDirectory, Directories.SNAPSHOT_SUBDIR), snapshot);
                for (File data : list(tableDirectory, f -> f.isFile() && f.name().endsWith("-Data.db")))
                    if (!new File(snapshotDirectory, data.name()).exists())
                        return;
            }
        }
        throw new UsageException("no system sstable of the data directories " + options.dataDirectories +
                                 " lies outside the snapshot " + snapshot);
    }

    /**
     * The directories of {@code system.paxos} to read: those of the data directories and of their snapshot. A data
     * directory or a snapshot without {@code system.paxos} is a problem; an empty snapshot directory is not.
     */
    private List<Source> sources(String snapshot)
    {
        List<Source> sources = new ArrayList<>();
        List<String> withoutPaxos = new ArrayList<>();
        boolean snapshotFound = false;
        for (File dataDirectory : options.dataDirectories)
        {
            // the node creates a directory of each table at its start in every data directory
            File systemDirectory = new File(dataDirectory, SchemaConstants.SYSTEM_KEYSPACE_NAME);
            File[] listed = systemDirectory.tryList(f -> f.isDirectory() && isPaxosDirectory(f));
            if (listed == null || listed.length == 0)
            {
                withoutPaxos.add(dataDirectory + (!dataDirectory.isDirectory() ? " (not a directory)"
                                                  : !systemDirectory.isDirectory() ? " (no system directory)"
                                                  : listed == null ? " (its system directory cannot be listed)"
                                                  : " (no system/paxos-<id>)"));
                continue;
            }
            Arrays.sort(listed, Comparator.comparing(File::toString));
            for (File tableDirectory : listed)
            {
                sources.add(new Source(DATA_DIRECTORY, tableDirectory, false));
                File snapshotDirectory = new File(new File(tableDirectory, Directories.SNAPSHOT_SUBDIR), snapshot);
                if (snapshotDirectory.isDirectory())
                {
                    sources.add(new Source("snapshot " + snapshot, snapshotDirectory, true));
                    snapshotFound = true;
                }
            }
        }
        if (sources.isEmpty())
            report.problems.add("no system/paxos-<id> in the data directories " + options.dataDirectories +
                                ": nothing was read");
        else if (!withoutPaxos.isEmpty())
            report.problems.add("no system/paxos-<id> in the data directories " + String.join(", ", withoutPaxos) +
                                ": their Paxos state was not read");
        if (!sources.isEmpty() && !snapshotFound)
            report.problems.add("the snapshot " + snapshot + " has no system/paxos-<id>/snapshots/" + snapshot +
                                ": its Paxos state was not read");
        return sources;
    }

    /** The table directories of a keyspace directory; empty when there is none. */
    private static List<File> tableDirectories(File keyspaceDirectory)
    {
        return list(keyspaceDirectory, File::isDirectory);
    }

    /** Whether {@code directory} is named {@code paxos-<id>}, or {@code paxos} before Cassandra 2.1. */
    private static boolean isPaxosDirectory(File directory)
    {
        String name = directory.name();
        return DseTableReader.isDirectoryOf(name, SystemKeyspace.PAXOS) || name.equals(SystemKeyspace.PAXOS);
    }

    /** The files of a directory accepted by {@code filter}, sorted; empty when it cannot be listed. */
    private static List<File> list(File directory, Predicate<File> filter)
    {
        File[] files = directory.tryList(filter);
        if (files == null)
            return List.of();
        List<File> sorted = new ArrayList<>(List.of(files));
        sorted.sort(Comparator.comparing(File::toString));
        return sorted;
    }

    /** This node's data center, and the nodes of each data center, from the options and the nodes files. */
    private void readDataCenters()
    {
        Path nodes = options.metadataDirectory.toPath().resolve("nodes");
        NodesEntry local = null;
        List<NodesEntry> peers = null;
        try
        {
            local = NodesEntry.readLocal(nodes);
        }
        catch (RuntimeException e)
        {
            report.problems.add(NodeInspector.cannotRead("nodes/local") + e.getMessage() + " (" + nodes + ')' +
                                DATA_CENTERS_UNKNOWN);
        }
        try
        {
            // a missing nodes/peers may be a lost one: the data centers then stay unknown
            if (Files.exists(nodes.resolve("peers")))
                peers = NodesEntry.readPeers(nodes);
        }
        catch (RuntimeException e)
        {
            report.problems.add(NodeInspector.cannotRead("nodes/peers") + e.getMessage() + " (" + nodes + ')' +
                                DATA_CENTERS_UNKNOWN);
        }
        if (options.dataCenter != null)
        {
            report.dataCenter = options.dataCenter;
            report.dataCenterSource = "--dc";
            if (local != null && local.dataCenter != null && !local.dataCenter.equals(options.dataCenter))
                report.problems.add("--dc " + options.dataCenter + " but " + nodes.resolve("local") +
                                    " records data center " + local.dataCenter);
        }
        else if (local != null && local.dataCenter != null)
        {
            report.dataCenter = local.dataCenter;
            report.dataCenterSource = nodes.resolve("local").toString();
        }
        else if (options.rackdcDataCenter != null)
        {
            report.dataCenter = options.rackdcDataCenter;
            report.dataCenterSource = "cassandra-rackdc.properties";
        }
        if (report.dataCenter == null)
            report.problems.add("this node's data center is unknown: neither --dc, nor the nodes files, nor " +
                                "cassandra-rackdc.properties name it" +
                                (options.rackdcUnreadable == null ? ""
                                                                  : " (cannot read cassandra-rackdc.properties " +
                                                                    options.rackdcUnreadable + ')'));
        if (local == null || local.dataCenter == null || peers == null)
            return;
        Map<String, Integer> counts = new TreeMap<>();
        counts.merge(local.dataCenter, 1, Integer::sum);
        for (NodesEntry peer : peers)
        {
            if (peer.dataCenter == null)
                return;
            counts.merge(peer.dataCenter, 1, Integer::sum);
        }
        nodesByDataCenter = counts;
        report.singleDataCenter = counts.size() == 1;
    }

    /**
     * This node's data center, and the nodes of each data center, on a node going back to DSE 5.1: from the options
     * and the {@code system.local} and {@code system.peers} of the snapshot, what DSE 5.1 recorded.
     */
    private void readDse51DataCenters(String snapshot)
    {
        String localSource = "system.local of the snapshot " + snapshot;
        String peersSource = "system.peers of the snapshot " + snapshot;
        String localDataCenter = null;
        try
        {
            List<NodesEntry> local = NodesEntry.readSystemTable(options.dataDirectories, snapshot, false);
            if (local.isEmpty())
                report.problems.add("no row in " + localSource + DATA_CENTERS_UNKNOWN);
            else
                localDataCenter = local.get(0).dataCenter;
        }
        catch (IOException | RuntimeException | AssertionError | FSError e) // a damaged big sstable
        {
            report.problems.add(NodeInspector.cannotRead(localSource) + NodeInspector.rootCause(e) +
                                DATA_CENTERS_UNKNOWN);
        }
        List<String> peerDataCenters = null;
        try
        {
            DseTableReader.TableRows peers = DseTableReader.read(options.dataDirectories, snapshot, "system", "peers",
                                                                 List.of("peer"), List.of(), true);
            // a snapshot holds a directory of every table, with sstables or not
            if (!peers.found)
            {
                report.problems.add("no directory of " + peersSource + DATA_CENTERS_UNKNOWN);
            }
            else
            {
                peerDataCenters = new ArrayList<>();
                for (UntypedResultSet.Row row : peers.rows)
                    peerDataCenters.add(row.has("data_center") ? row.getString("data_center") : null);
            }
        }
        catch (IOException | RuntimeException | AssertionError | FSError e)
        {
            report.problems.add(NodeInspector.cannotRead(peersSource) + NodeInspector.rootCause(e) +
                                DATA_CENTERS_UNKNOWN);
        }
        if (options.dataCenter != null)
        {
            report.dataCenter = options.dataCenter;
            report.dataCenterSource = "--dc";
            if (localDataCenter != null && !localDataCenter.equals(options.dataCenter))
                report.problems.add("--dc " + options.dataCenter + " but " + localSource + " records data center " +
                                    localDataCenter);
        }
        else if (localDataCenter != null)
        {
            report.dataCenter = localDataCenter;
            report.dataCenterSource = localSource;
        }
        else if (options.rackdcDataCenter != null)
        {
            report.dataCenter = options.rackdcDataCenter;
            report.dataCenterSource = "cassandra-rackdc.properties";
        }
        if (report.dataCenter == null)
            report.problems.add("this node's data center is unknown: neither --dc, nor " + localSource + ", nor " +
                                "cassandra-rackdc.properties name it" +
                                (options.rackdcUnreadable == null ? ""
                                                                  : " (cannot read cassandra-rackdc.properties " +
                                                                    options.rackdcUnreadable + ')'));
        if (localDataCenter == null || peerDataCenters == null || peerDataCenters.contains(null))
            return;
        Map<String, Integer> counts = new TreeMap<>();
        counts.merge(localDataCenter, 1, Integer::sum);
        for (String dataCenter : peerDataCenters)
            counts.merge(dataCenter, 1, Integer::sum);
        nodesByDataCenter = counts;
        report.singleDataCenter = counts.size() == 1;
    }

    /** That this node's data center is one {@link #nodesSource} or the replication of some keyspace name. */
    private void checkDataCenter()
    {
        if (report.dataCenter == null)
            return;
        Set<String> known = new TreeSet<>();
        if (nodesByDataCenter != null)
            known.addAll(nodesByDataCenter.keySet());
        for (Map<String, String> replication : keyspaces.values())
            if (NETWORK_TOPOLOGY_STRATEGY.equals(simpleName(replication.getOrDefault("class", ""))))
                for (String key : replication.keySet())
                    if (!"class".equals(key) && !"replication_factor".equals(key))
                        known.add(key);
        if (!known.isEmpty() && !known.contains(report.dataCenter))
            report.problems.add("data center " + report.dataCenter + " (" + report.dataCenterSource + ") is neither " +
                                "in " + nodesSource + " nor in the replication of any keyspace (" +
                                String.join(", ", known) + ')');
    }

    /** That every keyspace named with {@code --serial-consistency} is in the schema. */
    private void checkSerialConsistencies()
    {
        for (String keyspace : options.serialConsistencies.keySet())
            if (!ALL_KEYSPACES.equals(keyspace) && !keyspaces.containsKey(keyspace))
                report.problems.add("--serial-consistency names keyspace " + keyspace + ", which is in no schema read");
    }

    /** Reads {@code system_schema} of the data directories, then of the snapshot for what they do not have. */
    private void readSchema(String snapshot) throws UsageException
    {
        List<String> absent = new ArrayList<>();
        List<String> unreadable = new ArrayList<>();
        String liveLabel = "data directories";
        String snapshotLabel = "snapshot " + snapshot;
        boolean live = readSchema(null, liveLabel, absent, unreadable);
        boolean fromSnapshot = readSchema(snapshot, snapshotLabel, absent, unreadable);
        if (!live && !fromSnapshot)
        {
            List<String> reasons = new ArrayList<>(absent);
            reasons.addAll(report.problems);
            reasons.addAll(unreadable);
            throw new UsageException("cannot read system_schema in the data directories " + options.dataDirectories +
                                     " nor in their snapshot " + snapshot + ": " + String.join("; ", reasons));
        }
        for (String problem : unreadable)
            report.problems.add(problem + ": the tables are taken from the schema of the " +
                                (live ? liveLabel : snapshotLabel) + " alone");
    }

    /** Reads one schema; returns whether it was read, else adds why to {@code absent} or {@code unreadable}. */
    private boolean readSchema(@Nullable String snapshot, String label, List<String> absent, List<String> unreadable)
    {
        try
        {
            DseTableReader.TableRows keyspaceRows = readSchemaTable(snapshot, SchemaKeyspaceTables.KEYSPACES,
                                                                    List.of());
            DseTableReader.TableRows tableRows = readSchemaTable(snapshot, SchemaKeyspaceTables.TABLES,
                                                                 List.of("table_name"));
            DseTableReader.TableRows columnRows = readSchemaTable(snapshot, SchemaKeyspaceTables.COLUMNS,
                                                                  List.of("table_name", "column_name"));
            DseTableReader.TableRows typeRows = readSchemaTable(snapshot, SchemaKeyspaceTables.TYPES,
                                                                List.of("type_name"));
            if (keyspaceRows.rows.isEmpty() || tableRows.rows.isEmpty() || columnRows.rows.isEmpty())
            {
                absent.add("no schema in system_schema of the " + label + " (keyspaces, tables or columns has no row)");
                return false;
            }
            Map<String, Map<String, String>> replication = new HashMap<>();
            for (UntypedResultSet.Row row : keyspaceRows.rows)
                replication.put(row.getString("keyspace_name"),
                                row.has("replication") ? row.getFrozenTextMap("replication") : Map.of());
            Map<String, Types.RawBuilder> typeBuilders = new HashMap<>();
            for (UntypedResultSet.Row row : typeRows.rows)
                typeBuilders.computeIfAbsent(row.getString("keyspace_name"), Types::rawBuilder)
                            .add(row.getString("type_name"),
                                 row.has("field_names") ? row.getFrozenList("field_names", UTF8Type.instance)
                                                        : List.of(),
                                 row.has("field_types") ? row.getFrozenList("field_types", UTF8Type.instance)
                                                        : List.of());
            Map<String, Types> types = new HashMap<>();
            Map<String, String> typeProblems = new HashMap<>();
            for (Map.Entry<String, Types.RawBuilder> entry : typeBuilders.entrySet())
            {
                try
                {
                    types.put(entry.getKey(), entry.getValue().build());
                }
                catch (RuntimeException e)
                {
                    typeProblems.put(entry.getKey(), "the user types of keyspace " + entry.getKey() +
                                                     " cannot be loaded (" + e.getMessage() + ')');
                }
            }
            Map<String, Map<String, List<UntypedResultSet.Row>>> keyColumns = new HashMap<>();
            for (UntypedResultSet.Row row : columnRows.rows)
                if ("partition_key".equals(row.getString("kind")))
                    keyColumns.computeIfAbsent(row.getString("keyspace_name"), k -> new HashMap<>())
                              .computeIfAbsent(row.getString("table_name"), k -> new ArrayList<>())
                              .add(row);

            // merged once the whole schema is read, so that a schema that fails half-way adds nothing
            Map<UUID, Table> read = new HashMap<>();
            for (UntypedResultSet.Row row : tableRows.rows)
            {
                String keyspace = row.getString("keyspace_name");
                String table = row.getString("table_name");
                List<UntypedResultSet.Row> keyColumnRows = keyColumns.getOrDefault(keyspace, Map.of())
                                                                     .getOrDefault(table, List.of());
                read.putIfAbsent(row.getUUID("id"), table(keyspace, table, keyColumnRows,
                                                          types.getOrDefault(keyspace, Types.none()),
                                                          typeProblems.get(keyspace)));
            }
            for (Map.Entry<String, Map<String, String>> entry : replication.entrySet())
                keyspaces.putIfAbsent(entry.getKey(), entry.getValue());
            for (Map.Entry<UUID, Table> entry : read.entrySet())
                tables.putIfAbsent(entry.getKey(), entry.getValue());
            report.schemas.add(label);
            return true;
        }
        catch (IOException | RuntimeException e)
        {
            unreadable.add("cannot read system_schema of the " + label + " (" + e + ')');
            return false;
        }
    }

    private DseTableReader.TableRows readSchemaTable(@Nullable String snapshot, String table, List<String> clustering)
    throws IOException
    {
        return DseTableReader.read(options.dataDirectories, snapshot, SchemaConstants.SCHEMA_KEYSPACE_NAME, table,
                                   List.of("keyspace_name"), clustering, options.dse51);
    }

    private static Table table(String keyspace, String table, List<UntypedResultSet.Row> keyColumnRows, Types types,
                               @Nullable String typeProblem)
    {
        if (keyColumnRows.isEmpty())
            return new Table(keyspace, table, List.of(), "no partition key column in system_schema.columns");
        List<UntypedResultSet.Row> sorted = new ArrayList<>(keyColumnRows);
        sorted.sort(Comparator.comparingInt(r -> r.getInt("position")));
        List<KeyColumn> columns = new ArrayList<>();
        try
        {
            for (UntypedResultSet.Row row : sorted)
                columns.add(new KeyColumn(row.getString("column_name"),
                                          CQLTypeParser.parse(keyspace, row.getString("type"), types)));
        }
        catch (RuntimeException e)
        {
            return new Table(keyspace, table, List.of(), "the partition key types cannot be parsed (" +
                                                         e.getMessage() + ')' +
                                                         (typeProblem == null ? "" : "; " + typeProblem));
        }
        return new Table(keyspace, table, columns, null);
    }

    // ---- the scan ----

    /**
     * Reads the sstables of a directory, each on its own, into the source's entries of the report; the commits of a
     * snapshot sstable read whole go to {@link #snapshotCommits}, those of one that cannot be read count as missing.
     */
    private void scan(Source source)
    {
        PaxosRollbackReport.Directory directory = source.scanned;
        directory.source = source.label;
        directory.path = source.directory.toString();
        List<Descriptor> descriptors;
        try
        {
            descriptors = new ArrayList<>(DseTableReader.sstablesIn(source.directory));
        }
        catch (RuntimeException e)
        {
            String reason = e.getMessage() != null ? e.getMessage() : e.toString();
            directory.error = "cannot be listed: " + reason;
            report.problems.add("cannot list the sstables of " + source.directory + " (" + reason + ')');
            return;
        }
        descriptors.sort(Comparator.comparing(d -> d.baseFile().toString()));
        directory.sstables = descriptors.size();
        directory.rows = 0L;
        for (Descriptor descriptor : descriptors)
        {
            PaxosRollbackReport.SSTable sstable = new PaxosRollbackReport.SSTable();
            sstable.source = source.label;
            sstable.path = descriptor.baseFile().toString();
            sstable.format = descriptor.version.format.name() + ' ' + descriptor.version;
            source.sstables.add(sstable);
            Map<String, TimeUUID> commits = new HashMap<>();
            try
            {
                // streamed: only the rows listed, and the snapshot's commits, are kept
                DseTableReader.readSSTable(descriptor, options.dse51, PAXOS_KEY, PAXOS_CLUSTERING, (row, cells) -> {
                    sstable.rows++;
                    UUID cfId = row.getUUID("cf_id");
                    String rowKey = ByteBufferUtil.bytesToHex(row.getBytes("row_key"));
                    String key = cfId + "/" + rowKey;
                    if (source.snapshot)
                        recordCommit(row, key, commits);
                    PaxosRollbackReport.ListedRow listed = openRow(row, cells, nowInSeconds, source.label,
                                                                   descriptor.baseFile().name(), options.dse51);
                    if (listed == null && !source.snapshot)
                        listed = commitNotInSnapshot(row, snapshotCommits.get(key), source.label,
                                                     descriptor.baseFile().name(), options.dse51);
                    if (listed == null)
                        return;
                    sstable.rowsListed++;
                    partitions.computeIfAbsent(key, k -> {
                        PaxosRollbackReport.Partition p = new PaxosRollbackReport.Partition();
                        p.cfId = cfId.toString();
                        p.rowKey = rowKey;
                        return p;
                    }).rowsListed.add(listed);
                });
                commits.forEach((key, ballot) -> snapshotCommits.merge(key, ballot, PaxosRollback::later));
            }
            catch (IOException | RuntimeException | AssertionError | FSError e)
            {
                // the tool runs with -ea: a damaged sstable may fail an assertion of the reader
                sstable.error = e.toString();
                report.problems.add("cannot read " + sstable.path + " (" + e + ')');
            }
            report.rowsRead += sstable.rows;
            directory.rows += sstable.rows;
        }
    }

    /** Records the commit ballot of a snapshot row in {@code commits}, the latest of each partition. */
    private static void recordCommit(UntypedResultSet.Row row, String key, Map<String, TimeUUID> commits)
    {
        UUID commit = row.has("most_recent_commit_at") ? row.getUUID("most_recent_commit_at") : null;
        if (commit != null && commit.version() == 1)
            commits.merge(key, TimeUUID.fromUuid(commit), PaxosRollback::later);
    }

    private static TimeUUID later(TimeUUID a, TimeUUID b)
    {
        return a.compareTo(b) >= 0 ? a : b;
    }

    /**
     * The commit of a row outside the snapshot that the snapshot does not hold, or holds at an earlier ballot; null if
     * there is none. A serial read of the partition through another node sends it to the replicas of its quorum.
     *
     * @param snapshotCommit the ballot of the latest commit of the partition in the snapshot; null when none
     */
    @Nullable
    private static PaxosRollbackReport.ListedRow commitNotInSnapshot(UntypedResultSet.Row row,
                                                                     @Nullable TimeUUID snapshotCommit, String source,
                                                                     String sstable, boolean dse51)
    {
        if (!row.has("most_recent_commit_at"))
            return null;
        UUID commit = row.getUUID("most_recent_commit_at");
        boolean timeUuid = commit.version() == 1;
        // held: the same ballot, or one of a later timestamp; Paxos v1 orders commits by timestamp only, so another
        // ballot of the same timestamp is listed
        if (timeUuid && snapshotCommit != null &&
            (snapshotCommit.equals(commit) || snapshotCommit.uuidTimestamp() > commit.timestamp()))
            return null;
        PaxosRollbackReport.ListedRow lost = new PaxosRollbackReport.ListedRow();
        lost.source = source;
        lost.sstable = sstable;
        lost.mostRecentCommitAt = commit.toString();
        lost.commitNotInSnapshot = true;
        lost.version = row.has("most_recent_commit_version") ? row.getInt("most_recent_commit_version") : null;
        lost.writtenBy = writtenBy(lost.version, dse51);
        if (!timeUuid)
            lost.note = "the commit's ballot is not a time UUID, so it cannot be compared with the snapshot's";
        return lost;
    }

    /**
     * Which product wrote a row of {@code system.paxos}, by its {@code proposal_version} or commit version: DSE 5.1 at
     * 10 or 11 for a node going back to it ({@code dse51}).
     */
    private static String writtenBy(@Nullable Integer version, boolean dse51)
    {
        if (dse51)
            return version == null || decodingVersion(version, true) < 0 ? "unknown"
                   : version < MessagingService.VERSION_40 ? DSE_51 : HCD;
        return version == null || version < MessagingService.VERSION_40 ? "unknown"
               : version >= DseCompat.DSE_60_VERSION ? DSE : HCD;
    }

    /**
     * The open round of a row of {@code system.paxos}, null if none; a doubtful row is listed (one read too many is
     * harmless), and so is a proposal whose later commit expires first within the margin: DSE reads it alone then.
     */
    @Nullable
    private static PaxosRollbackReport.ListedRow openRow(UntypedResultSet.Row row, Row cells, long nowInSeconds,
                                                         String source, String sstable, boolean dse51)
    {
        if (!row.has("proposal_ballot"))
            return null;
        UUID proposal = row.getUUID("proposal_ballot");
        UUID commit = row.has("most_recent_commit_at") ? row.getUUID("most_recent_commit_at") : null;
        List<String> notes = new ArrayList<>();
        if (proposal.version() != 1 || (commit != null && commit.version() != 1))
        {
            notes.add("a ballot is not a time UUID, so the order of the proposal and the commit is unknown");
        }
        else if (commit != null && proposal.timestamp() <= commit.timestamp())
        {
            Cell<?> commitCell = cell(cells, "most_recent_commit_at");
            Cell<?> proposalCell = cell(cells, "proposal_ballot");
            if (commitCell == null || !commitCell.isExpiring() ||
                commitCell.localDeletionTime() >= nowInSeconds + COMMIT_EXPIRY_MARGIN_SECONDS ||
                (proposalCell != null && proposalCell.isExpiring() &&
                 proposalCell.localDeletionTime() <= commitCell.localDeletionTime()))
                return null;
            notes.add("the later commit expires at " + Instant.ofEpochSecond(commitCell.localDeletionTime()) +
                      ", before the proposal");
        }

        PaxosRollbackReport.ListedRow open = new PaxosRollbackReport.ListedRow();
        open.source = source;
        open.sstable = sstable;
        open.proposalBallot = proposal.toString();
        open.mostRecentCommitAt = commit == null ? null : commit.toString();
        Integer proposalVersion = row.has("proposal_version") ? row.getInt("proposal_version") : null;
        open.version = proposalVersion;
        int decodingVersion = proposalVersion == null ? -1 : decodingVersion(proposalVersion, dse51);
        open.writtenBy = writtenBy(proposalVersion, dse51);
        ByteBuffer update = row.has("proposal") ? row.getBytes("proposal") : null;
        if (update == null || !update.hasRemaining() || proposalVersion == null)
        {
            notes.add("the proposal or its version is missing");
        }
        else if (decodingVersion < 0)
        {
            notes.add("proposal_version " + proposalVersion + " is not a known " + (dse51 ? DSE_51 : "DSE 6") +
                      " or HCD 2.0 version: whether the proposal is empty is unknown");
        }
        else
        {
            try
            {
                open.emptyProposal = PartitionUpdate.PartitionUpdateSerializer.isEmpty(update,
                                                                                      DeserializationHelper.Flag.LOCAL,
                                                                                      null, decodingVersion);
            }
            catch (IOException | RuntimeException e)
            {
                notes.add("the proposal cannot be decoded (" + e + "): whether it is empty is unknown");
            }
        }
        open.note = notes.isEmpty() ? null : String.join("; ", notes);
        return open;
    }

    /**
     * The version to decode a proposal stored at {@code storedVersion}; -1 when neither the DSE release the node goes
     * back to ({@code dse51}: 10 and 11, else DSE 6's) nor HCD 2.0 wrote it.
     */
    private static int decodingVersion(int storedVersion, boolean dse51)
    {
        if (dse51 ? storedVersion < MessagingService.VERSION_30 || storedVersion >= DseCompat.DSE_60_VERSION
                  : storedVersion < MessagingService.VERSION_40)
            return -1;
        try
        {
            return DseCompat.storedDecodingVersion(storedVersion);
        }
        catch (IllegalArgumentException e)
        {
            return -1;
        }
    }

    /** The cell of a column of a row; null when the row has none. */
    @Nullable
    private static Cell<?> cell(Row row, String column)
    {
        for (Cell<?> cell : row.cells())
            if (cell.column().name.toString().equals(column))
                return cell;
        return null;
    }

    // ---- the plan ----

    private void plan(PaxosRollbackReport.Partition partition)
    {
        Table table = tables.get(UUID.fromString(partition.cfId));
        if (table == null)
        {
            manual(partition, "table " + partition.cfId + " is in no schema read (" +
                              String.join(", ", report.schemas) + ')');
            return;
        }
        partition.keyspace = table.keyspace;
        partition.table = table.name;
        if (table.problem != null)
        {
            manual(partition, "the partition key of " + named(table) + " cannot be decoded: " + table.problem);
            return;
        }
        String where = where(table, partition);
        if (where == null)
            return;
        partition.where = where;
        List<String> keyColumns = new ArrayList<>();
        for (KeyColumn column : table.partitionKey)
            keyColumns.add(ColumnIdentifier.quote(column.name));
        partition.select = "SELECT " + String.join(", ", keyColumns) + " FROM " + qualified(table) + " WHERE " +
                           where + " LIMIT 1;";

        Replication replication = replication(table.keyspace);
        boolean noReplica = Integer.valueOf(0).equals(replication.total);
        if (!replication.nodeLocal && (noReplica || Integer.valueOf(0).equals(replication.local)))
        {
            // this node holds Paxos state of the keyspace, so it is one of its replicas
            manual(partition, replication.description + ": " +
                              (noReplica ? "no replica"
                                         : "no replica in data center " + report.dataCenter + " (" +
                                           report.dataCenterSource + ')') +
                              ", yet this node holds Paxos state of it");
            return;
        }
        String given = options.serialConsistencies.get(table.keyspace);
        String override = given != null ? given : options.serialConsistencies.get(ALL_KEYSPACES);
        boolean commitsOnly = true;
        for (PaxosRollbackReport.ListedRow row : partition.rowsListed)
            commitsOnly &= Boolean.TRUE.equals(row.commitNotInSnapshot);
        if (override != null)
        {
            partition.reads.add(read(override, replication, "--serial-consistency " +
                                                            (given != null ? table.keyspace : ALL_KEYSPACES) + '=' +
                                                            override, commitsOnly));
        }
        else if (replication.localOnly)
        {
            partition.reads.add(read(SERIAL, replication, "every replica is in this node's data center, so SERIAL " +
                                                          "and LOCAL_SERIAL are the same quorum", commitsOnly));
        }
        else
        {
            // a serial read at the other quorum can complete an old proposal over a newer committed value
            partition.reads.add(new PaxosRollbackReport.Read(null, Action.CHOOSE,
                                                             replication.description + ": SERIAL and LOCAL_SERIAL " +
                                                             "may be different quorums" +
                                                             (replication.unknown == null ? ""
                                                                                          : " (" + replication.unknown +
                                                                                            ')')));
        }
    }

    private static void manual(PaxosRollbackReport.Partition partition, String reason)
    {
        partition.reads.add(new PaxosRollbackReport.Read(null, Action.MANUAL, reason));
    }

    /**
     * The read at one serial consistency: no protection at 1 replica (this node is the whole quorum), and none needed
     * there for commits only; none where QUORUM (LOCAL_QUORUM) of the schema's factor is above the replicas a read can
     * reach; a read after DSE starts at 2 (no quorum without this node); else the read, also when the replicas cannot
     * be counted. {@code EverywhereStrategy} at LOCAL_SERIAL: {@link #readEverywhere}.
     *
     * @param commitsOnly whether the partition is listed only for commits the snapshot does not hold
     */
    private PaxosRollbackReport.Read read(String consistency, Replication replication, String why, boolean commitsOnly)
    {
        String prefix = replication.description + "; " + why + ": ";
        if (replication.nodeLocal)
            return new PaxosRollbackReport.Read(consistency, Action.SKIPPED,
                                                prefix + "the keyspace is local to each node");
        boolean serial = SERIAL.equals(consistency);
        Integer replicas = serial ? replication.total : replication.local;
        String what = serial ? "total replication factor" : "replication factor in data center " + report.dataCenter;
        if (replicas == null)
            return new PaxosRollbackReport.Read(consistency, Action.READ, prefix + replication.unknown);
        if (replicas == 1)
            return new PaxosRollbackReport.Read(consistency, commitsOnly ? Action.SKIPPED : Action.CANNOT_PROTECT,
                                                prefix + what + " 1: this node is the whole quorum" +
                                                (commitsOnly ? ", so no other replica holds a proposal" : ""));
        if (!serial && replication.everywhere)
            return readEverywhere(consistency, replication, prefix);
        // a replayed proposal is committed, and the data read, at QUORUM (LOCAL_QUORUM) of the schema's factor
        int factor = serial ? replication.totalFactor : replication.localFactor;
        int reachable = replicas == 2 ? replicas : replicas - 1;
        if (factor / 2 + 1 > reachable)
            return new PaxosRollbackReport.Read(consistency, Action.MANUAL,
                                                prefix + what + ' ' + factor + " on " + replicas + " replicas: " +
                                                (serial ? "QUORUM" : "LOCAL_QUORUM") + " needs " + (factor / 2 + 1) +
                                                (replicas == 2 ? ", and 2 exist" : ", and " + reachable +
                                                                                   " are up without this node") +
                                                // a round prepares on a majority of the replicas that exist
                                                (replicas % 2 == 1 && factor / 2 + 1 <= replicas
                                                 ? "; with an odd number of replicas, a read once DSE runs cannot " +
                                                   "protect a round"
                                                 : ""));
        if (replicas == 2)
            return new PaxosRollbackReport.Read(consistency, Action.AFTER_START,
                                                prefix + what + " 2: no quorum without this node, so the read runs " +
                                                "through it once DSE runs, before another replica is rolled back");
        return new PaxosRollbackReport.Read(consistency, Action.READ, prefix + what + ' ' + replicas);
    }

    /**
     * The read at LOCAL_SERIAL of {@code EverywhereStrategy}, of 2 replicas or more in this data center. A round
     * prepares on a quorum of this data center's replicas; an upgraded node and DSE 5.1 also count every replica of
     * the keyspace for LOCAL_QUORUM, DSE 6 those of the data center.
     * <ul>
     * <li>{@code READ} where an upgraded node finds its quorum up in this data center without this node: before DSE
     * starts, any node of this data center can run the read, and every quorum it prepares on meets the replicas of
     * a round this node took part in.</li>
     * <li>{@code AFTER_START}, through this node once DSE runs on it, where this data center has an even number of
     * replicas, so that every quorum with this node meets the others of such a round, and the release it goes back
     * to finds its LOCAL_QUORUM there.</li>
     * <li>{@code MANUAL} otherwise: before DSE starts through a DSE 6 node of this data center, which needs less
     * than an upgraded node, else not protected; on DSE 5.1, or where the quorum is above this data center's
     * replicas, not protected.</li>
     * </ul>
     */
    private PaxosRollbackReport.Read readEverywhere(String consistency, Replication replication, String prefix)
    {
        int all = replication.total;
        int local = replication.local;
        int quorum = all / 2 + 1;
        int prepare = local / 2 + 1;
        String dataCenter = report.dataCenter;
        String release = options.dse51 ? "DSE 5.1" : "DSE 6";
        String counted = prefix + "an upgraded node's LOCAL_QUORUM counts all " + all + " replicas and needs " +
                         quorum + " in data center " + dataCenter;
        String up = ", and " + (local - 1) + (local == 2 ? " is" : " are") + " up without this node";
        if (quorum <= local - 1)
            return new PaxosRollbackReport.Read(consistency, Action.READ, counted + up);
        int afterStart = options.dse51 ? quorum : prepare;
        if (afterStart > local)
            return new PaxosRollbackReport.Read(consistency, Action.MANUAL,
                                                counted + ", and " + local + " exist: no serial read can succeed");
        if (local % 2 == 0)
            return new PaxosRollbackReport.Read(consistency, Action.AFTER_START,
                                                counted + up + "; " + release + " needs " + afterStart + " of the " +
                                                local + ", so the read runs through this node once DSE runs, " +
                                                "before another replica is rolled back");
        String odd = counted + up + "; once DSE runs, a quorum of the " + local + " replicas with this node can " +
                     "miss those of a round it took part in";
        if (options.dse51)
            return new PaxosRollbackReport.Read(consistency, Action.MANUAL, odd + ": the round cannot be protected");
        return new PaxosRollbackReport.Read(consistency, Action.MANUAL,
                                            odd + ": run the read before DSE starts through a DSE 6 node of data " +
                                            "center " + dataCenter + " (DSE 6 needs " + prepare + " of the " +
                                            local + "); without one, the round cannot be protected");
    }

    private static String simpleName(String className)
    {
        String prefix = NodeInspector.LOCATOR_PACKAGE;
        return className.startsWith(prefix) ? className.substring(prefix.length()) : className;
    }

    /**
     * The replication of a keyspace, from its schema row, this node's data center and {@link #nodesSource}; a factor
     * above the nodes it lists (in a data center for {@code NetworkTopologyStrategy}) counts as those nodes.
     */
    private Replication replication(String keyspace)
    {
        Map<String, String> options = keyspaces.getOrDefault(keyspace, Map.of());
        String className = options.getOrDefault("class", "unknown");
        String dataCenter = report.dataCenter;
        boolean singleDataCenter = nodesByDataCenter != null && nodesByDataCenter.size() == 1;
        String dataCenterUnknown = "this node's data center is unknown";
        String prefix = "keyspace " + keyspace + ": ";
        // without the nodes files the schema's factors are taken as the replicas
        String nodesUnknown = nodesByDataCenter == null ? " (the node counts are unknown: a factor above the " +
                                                          "nodes is not detected)"
                                                        : "";
        try
        {
            switch (simpleName(className))
            {
                case SIMPLE_STRATEGY:
                {
                    int factor = ReplicationFactor.fromString(options.get("replication_factor")).allReplicas;
                    String description = prefix + "SimpleStrategy, replication factor " + factor + nodesUnknown;
                    int replicas = factor;
                    if (nodesByDataCenter != null)
                    {
                        int nodes = 0;
                        for (int n : nodesByDataCenter.values())
                            nodes += n;
                        if (nodes < factor)
                        {
                            replicas = nodes;
                            description += " (" + count(nodes, "node", "nodes") + " in " + nodesSource + ')';
                        }
                    }
                    if (singleDataCenter)
                        return new Replication(description, replicas, replicas, factor, factor, null, true, false);
                    return new Replication(description, replicas, null, factor, null,
                                           dataCenter == null ? dataCenterUnknown
                                                              : nodesSource + " do not show a single data center",
                                           false, false);
                }
                case NETWORK_TOPOLOGY_STRATEGY:
                {
                    Map<String, Integer> factors = new TreeMap<>();
                    // the schema stores one entry per data center; replication_factor is a CREATE KEYSPACE shorthand
                    for (Map.Entry<String, String> entry : options.entrySet())
                    {
                        if ("class".equals(entry.getKey()) || "replication_factor".equals(entry.getKey()))
                            continue;
                        factors.put(entry.getKey(), ReplicationFactor.fromString(entry.getValue()).allReplicas);
                    }
                    String description = prefix + "NetworkTopologyStrategy " + factors + nodesUnknown;
                    Map<String, Integer> byDataCenter = new TreeMap<>(factors);
                    if (nodesByDataCenter != null)
                    {
                        List<String> fewer = new ArrayList<>();
                        for (Map.Entry<String, Integer> entry : byDataCenter.entrySet())
                        {
                            int nodes = nodesByDataCenter.getOrDefault(entry.getKey(), 0);
                            if (nodes < entry.getValue())
                            {
                                fewer.add(count(nodes, "node", "nodes") + " in data center " + entry.getKey());
                                entry.setValue(nodes);
                            }
                        }
                        if (!fewer.isEmpty())
                            description += " (" + String.join(", ", fewer) + " in " + nodesSource + ')';
                    }
                    int total = 0;
                    int totalFactor = 0;
                    for (String dc : factors.keySet())
                    {
                        total += byDataCenter.get(dc);
                        totalFactor += factors.get(dc);
                    }
                    if (dataCenter == null)
                        return new Replication(description, total, null, totalFactor, null, dataCenterUnknown, false,
                                               false);
                    int local = byDataCenter.getOrDefault(dataCenter, 0);
                    int localFactor = factors.getOrDefault(dataCenter, 0);
                    return new Replication(description, total, local, totalFactor, localFactor, null,
                                           local > 0 && localFactor == totalFactor, false);
                }
                case EVERYWHERE_STRATEGY:
                {
                    // DSE's strategy of a replica on every node: LOCAL_SERIAL in readEverywhere()
                    String description = prefix + "EverywhereStrategy";
                    if (nodesByDataCenter == null || dataCenter == null)
                        return new Replication(description, null, null, null, null,
                                               nodesSource + " do not tell how many nodes each data center has",
                                               false, false);
                    int total = 0;
                    for (int nodes : nodesByDataCenter.values())
                        total += nodes;
                    int local = nodesByDataCenter.getOrDefault(dataCenter, 0);
                    return new Replication(description + " (" + total + " nodes in " + nodesSource + ", " + local +
                                           " in data center " + dataCenter + ')',
                                           total, local, total, local, true, null, local == total, false);
                }
                case LOCAL_STRATEGY:
                    return new Replication(prefix + "LocalStrategy", null, null, null, null, null, true, true);
                default:
                    return new Replication(prefix + "replication " + options, null, null, null, null,
                                           "the replication class " + className + " is unknown", false, false);
            }
        }
        catch (RuntimeException e)
        {
            return new Replication(prefix + "replication " + options, null, null, null, null,
                                   "the replication cannot be read (" + e.getMessage() + ')', false, false);
        }
    }

    /** The partition key as a CQL condition; null, the partition marked for manual handling, when it cannot be. */
    @Nullable
    private static String where(Table table, PaxosRollbackReport.Partition partition)
    {
        ByteBuffer key = ByteBufferUtil.hexToBytes(partition.rowKey);
        List<KeyColumn> columns = table.partitionKey;
        ByteBuffer[] components;
        if (columns.size() == 1)
        {
            components = new ByteBuffer[]{ key };
        }
        else
        {
            List<AbstractType<?>> types = new ArrayList<>(columns.size());
            for (KeyColumn column : columns)
                types.add(column.type);
            try
            {
                components = CompositeType.getInstance(types).split(key);
                if (components.length != columns.size() ||
                    !CompositeType.build(ByteBufferAccessor.instance, components).equals(key))
                    components = null;
            }
            catch (RuntimeException e)
            {
                components = null;
            }
            if (components == null)
            {
                manual(partition, "row_key 0x" + partition.rowKey + " is not a composite of the " + columns.size() +
                                  " partition key columns of " + named(table));
                return null;
            }
        }
        List<String> conditions = new ArrayList<>();
        for (int i = 0; i < columns.size(); i++)
        {
            KeyColumn column = columns.get(i);
            String literal = literal(table.keyspace, column.name, column.type, components[i], partition);
            if (literal == null)
            {
                manual(partition, "the value 0x" + ByteBufferUtil.bytesToHex(components[i]) + " of " + column.name +
                                  " (" + column.type.asCQL3Type() + ") of " + named(table) + " has no CQL " +
                                  "literal");
                return null;
            }
            conditions.add(ColumnIdentifier.quote(column.name) + " = " + literal);
        }
        return String.join(" AND ", conditions);
    }

    /**
     * A partition key value as a CQL literal that parses back to the same bytes; else, for a valid value of a native
     * type, {@code blobAs<type>(0x...)} with a note on the partition; null when neither works.
     */
    @Nullable
    private static String literal(String keyspace, String name, AbstractType<?> type, ByteBuffer value,
                                  PaxosRollbackReport.Partition partition)
    {
        CQL3Type cqlType = type.asCQL3Type();
        try
        {
            type.validate(value);
        }
        catch (RuntimeException e)
        {
            return null;
        }
        try
        {
            String literal = quotedLiteral(type, value);
            if (Terms.asBytes(keyspace, literal, type).equals(value))
                return literal;
        }
        catch (RuntimeException e)
        {
            // rendered as a blob below, when the type is native
        }
        if (cqlType instanceof CQL3Type.Native)
        {
            String typeName = cqlType.toString();
            partition.notes.add("the value of " + name + " (" + typeName + ") is written as a blob");
            return "blobAs" + Character.toUpperCase(typeName.charAt(0)) + typeName.substring(1) + "(0x" +
                   ByteBufferUtil.bytesToHex(value) + ')';
        }
        return null;
    }

    /**
     * The CQL literal of {@code value} with the field names of user types quoted, as {@link #qualified} quotes names:
     * CQL3Type writes them unquoted unless this software reserves them.
     */
    private static String quotedLiteral(AbstractType<?> type, @Nullable ByteBuffer value)
    {
        if (value == null)
            return "null";
        if (!type.referencesUserTypes())
            return type.asCQL3Type().toCQLLiteral(value);
        if (type instanceof TupleType)
        {
            TupleType tuple = (TupleType) type;
            UserType udt = type instanceof UserType ? (UserType) type : null;
            ByteBuffer[] components = tuple.split(ByteBufferAccessor.instance, value);
            StringBuilder literal = new StringBuilder(udt != null ? "{" : "(");
            for (int i = 0; i < components.length; i++)
            {
                if (i > 0)
                    literal.append(", ");
                if (udt != null)
                    literal.append(ColumnIdentifier.quote(udt.fieldNameAsString(i))).append(": ");
                literal.append(quotedLiteral(tuple.type(i), components[i]));
            }
            return literal.append(udt != null ? '}' : ')').toString();
        }
        if (type instanceof ListType || type instanceof SetType || type instanceof MapType)
        {
            MapType<?, ?> map = type instanceof MapType ? (MapType<?, ?>) type : null;
            AbstractType<?> elements = type instanceof ListType ? ((ListType<?>) type).getElementsType()
                                     : type instanceof SetType ? ((SetType<?>) type).getElementsType()
                                     : map.getKeysType();
            int size = CollectionSerializer.readCollectionSize(value, ByteBufferAccessor.instance);
            int offset = CollectionSerializer.sizeOfCollectionSize();
            StringBuilder literal = new StringBuilder(type instanceof ListType ? "[" : "{");
            for (int i = 0; i < size; i++)
            {
                if (i > 0)
                    literal.append(", ");
                ByteBuffer element = CollectionSerializer.readValue(value, ByteBufferAccessor.instance, offset);
                offset += CollectionSerializer.sizeOfValue(element, ByteBufferAccessor.instance);
                literal.append(quotedLiteral(elements, element));
                if (map != null)
                {
                    ByteBuffer mapped = CollectionSerializer.readValue(value, ByteBufferAccessor.instance, offset);
                    offset += CollectionSerializer.sizeOfValue(mapped, ByteBufferAccessor.instance);
                    literal.append(": ").append(quotedLiteral(map.getValuesType(), mapped));
                }
            }
            return literal.append(type instanceof ListType ? ']' : '}').toString();
        }
        // any other type, such as a vector (DSE has none): field names as CQL3Type writes them
        return type.asCQL3Type().toCQLLiteral(value);
    }

    /** The table's name in the CQL run on DSE, quoted: DSE reserves words this software does not, such as default. */
    private static String qualified(Table table)
    {
        return ColumnIdentifier.quote(table.keyspace) + '.' + ColumnIdentifier.quote(table.name);
    }

    /** The table's name in the messages of the report, as the names of its columns there: unquoted. */
    private static String named(Table table)
    {
        return table.keyspace + '.' + table.name;
    }

    // ---- output ----

    /** The file of the LOCAL_SERIAL reads written next to the file of the SERIAL reads {@code cql}. */
    static Path localSerialFile(Path cql)
    {
        String name = cql.getFileName().toString();
        String local = (name.endsWith(".cql") ? name.substring(0, name.length() - 4) : name) + "-local-serial.cql";
        return cql.resolveSibling(local);
    }

    /** The file of the reads to run once DSE runs on this node, next to the file of the SERIAL reads {@code cql}. */
    static Path afterStartFile(Path cql)
    {
        String name = cql.getFileName().toString();
        return cql.resolveSibling((name.endsWith(".cql") ? name.substring(0, name.length() - 4) : name) +
                                  "-after-start.cql");
    }

    /** The partitions read at {@code consistency} once DSE runs on this node. */
    private static List<PaxosRollbackReport.Partition> readAfterStart(PaxosRollbackReport report, String consistency)
    {
        List<PaxosRollbackReport.Partition> read = new ArrayList<>();
        for (PaxosRollbackReport.Partition partition : report.partitions)
            for (PaxosRollbackReport.Read r : partition.reads)
                if (consistency.equals(r.consistency) && r.action == Action.AFTER_START)
                    read.add(partition);
        return read;
    }

    /** The cqlsh input of the reads to run through this node once DSE runs on it, at both serial consistencies. */
    static String cqlAfterStart(PaxosRollbackReport report)
    {
        StringBuilder out = new StringBuilder();
        writeCqlAfterStart(report, out);
        return out.toString();
    }

    /** Writes {@link #cqlAfterStart} to {@code writer}: the header in one piece, then one statement at a time. */
    static void writeCqlAfterStart(PaxosRollbackReport report, Appendable writer)
    {
        StringBuilder out = new StringBuilder();
        if (PaxosRollbackReport.NEEDS_ATTENTION.equals(report.result))
            out.append(attention(report, null));
        out.append("-- Serial reads of ").append(report.hostname)
           .append(" to run once DSE runs on it again after its rollback.\n");
        out.append("-- Written by ").append(NodeReport.TOOL).append(' ').append(report.softwareVersion)
           .append(" at ").append(report.generatedAt).append(".\n");
        out.append("-- ").append(validity(report)).append('\n');
        out.append("-- Run it through this node once DSE runs on it, with every other replica of these partitions up, ")
           .append("and before\n")
           .append("-- another replica of these keyspaces is rolled back: cqlsh <this node> -f <this file>.\n");
        out.append("-- Run it again until no statement fails.\n");
        out.append(QUORUM_CAVEAT);
        List<PaxosRollbackReport.Partition> serial = readAfterStart(report, SERIAL);
        List<PaxosRollbackReport.Partition> localSerial = readAfterStart(report, LOCAL_SERIAL);
        if (serial.isEmpty() && localSerial.isEmpty())
        {
            out.append("-- No read is needed after DSE starts.\n");
            append(writer, out.toString());
            return;
        }
        if (report.singleDataCenter == null)
            out.append(NODE_COUNTS_UNKNOWN);
        append(writer, out.toString());
        for (String consistency : List.of(SERIAL, LOCAL_SERIAL))
        {
            List<PaxosRollbackReport.Partition> partitions = SERIAL.equals(consistency) ? serial : localSerial;
            if (partitions.isEmpty())
                continue;
            append(writer, "CONSISTENCY " + consistency + ";\n");
            for (PaxosRollbackReport.Partition partition : partitions)
                append(writer, partition.select + '\n');
        }
    }

    private static void append(Appendable out, String text)
    {
        try
        {
            out.append(text);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /** The partitions whose read at {@code consistency} is listed. */
    private static List<PaxosRollbackReport.Partition> readAt(PaxosRollbackReport report, String consistency)
    {
        List<PaxosRollbackReport.Partition> read = new ArrayList<>();
        for (PaxosRollbackReport.Partition partition : report.partitions)
            for (PaxosRollbackReport.Read r : partition.reads)
                if (consistency.equals(r.consistency) && r.action == Action.READ)
                    read.add(partition);
        return read;
    }

    /**
     * The cqlsh input of the reads of the report at {@code consistency}: SERIAL reads go through any other node,
     * LOCAL_SERIAL ones through a node of this node's data center, hence a file each.
     */
    static String cql(PaxosRollbackReport report, String consistency)
    {
        StringBuilder out = new StringBuilder();
        writeCql(report, consistency, out);
        return out.toString();
    }

    /** Writes {@link #cql} to {@code writer}: the header in one piece, then one statement at a time. */
    static void writeCql(PaxosRollbackReport report, String consistency, Appendable writer)
    {
        String dataCenter = report.dataCenter == null ? "<this node's data center>" : report.dataCenter;
        StringBuilder out = new StringBuilder();
        if (PaxosRollbackReport.NEEDS_ATTENTION.equals(report.result))
            out.append(attention(report, consistency));
        out.append("-- ").append(consistency).append(" reads completing the open Paxos rounds of ")
           .append(report.hostname).append(", and sending on the commits its restore drops, before its rollback to ")
           .append("DSE.\n");
        out.append("-- Written by ").append(NodeReport.TOOL).append(' ').append(report.softwareVersion)
           .append(" at ").append(report.generatedAt).append(".\n");
        out.append("-- ").append(validity(report)).append('\n');
        if (SERIAL.equals(consistency))
            out.append("-- Run it through another node, with every other replica of these partitions up: ")
               .append("cqlsh <node> -f <this file>.\n");
        else
            out.append("-- Run it through another node of data center ").append(dataCenter)
               .append(", with every other replica of these partitions in that data center up: ")
               .append("cqlsh <node> -f <this file>.\n");
        out.append("-- Run it again until no statement fails. Do not start DSE before every read has succeeded.\n");
        out.append(QUORUM_CAVEAT);
        List<PaxosRollbackReport.Partition> partitions = readAt(report, consistency);
        if (partitions.isEmpty())
        {
            out.append("-- No read is needed at ").append(consistency).append(".\n");
            append(writer, out.toString());
            return;
        }
        if (report.singleDataCenter == null)
            out.append(NODE_COUNTS_UNKNOWN);
        out.append("CONSISTENCY ").append(consistency).append(";\n");
        append(writer, out.toString());
        for (PaxosRollbackReport.Partition partition : partitions)
            append(writer, partition.select + '\n');
    }

    /**
     * The first line of a cqlsh file of a report that needs attention: what the file leaves out; {@code consistency} is
     * null for the file of both.
     */
    private static String attention(PaxosRollbackReport report, @Nullable String consistency)
    {
        long undecided = 0;
        for (PaxosRollbackReport.Partition partition : report.partitions)
        {
            for (PaxosRollbackReport.Read read : partition.reads)
            {
                if ((read.consistency == null || consistency == null || consistency.equals(read.consistency)) &&
                    (read.action == Action.CHOOSE || read.action == Action.MANUAL ||
                     read.action == Action.CANNOT_PROTECT))
                {
                    undecided++;
                    break;
                }
            }
        }
        List<String> parts = new ArrayList<>();
        if (undecided > 0)
            parts.add(count(undecided, "partition needs", "partitions need") + " a decision");
        if (!report.problems.isEmpty())
            parts.add("the report lists " + count(report.problems.size(), "problem", "problems"));
        if (parts.isEmpty())
            return "-- NOTE: this file leaves nothing out; the other serial consistency needs attention.\n";
        return "-- INCOMPLETE: " + String.join("; ", parts) + ". See the report before running this file.\n";
    }

    private static String validity(PaxosRollbackReport report)
    {
        return "Run the tool again if DSE does not start before " + report.validUntil + '.';
    }

    private static String count(long n, String singular, String plural)
    {
        return n + " " + (n == 1 ? singular : plural);
    }

    private static String actionName(PaxosRollbackReport.Read read)
    {
        return (read.action == Action.CANNOT_PROTECT ? "CANNOT BE PROTECTED" : read.action.name()) +
               (read.consistency == null ? "" : " at " + read.consistency);
    }

    private static String describe(PaxosRollbackReport.Read read)
    {
        return actionName(read) + ": " + read.reason;
    }

    private static boolean sameReads(List<PaxosRollbackReport.Read> reads, List<PaxosRollbackReport.Read> others)
    {
        if (reads.size() != others.size())
            return false;
        for (int i = 0; i < reads.size(); i++)
            if (!describe(reads.get(i)).equals(describe(others.get(i))))
                return false;
        return true;
    }

    private static String describe(PaxosRollbackReport.Directory directory)
    {
        if (directory.error != null)
            return directory.error;
        return count(directory.sstables, "sstable", "sstables") + ", " + count(directory.rows, "row", "rows");
    }

    /**
     * Prints the report. Past {@link #PRINTED_PARTITIONS} partitions they are counted by table, and past
     * {@link #PRINTED_READS} reads the cqlsh input is not printed: {@code --json} and {@code --cql} hold them.
     */
    static void print(PaxosRollbackReport report, PrintStream out)
    {
        boolean dse51 = DSE_51.equals(report.rollbackTo);
        String nodesSource = nodesSource(dse51);
        out.println((dse51 ? DSE_51 : "DSE 6") + " rollback: open Paxos rounds of this node and the commits the " +
                    "restore drops (" + NodeReport.TOOL + ' ' + report.softwareVersion + ')');
        out.println("Precondition, not verified by the tool: HCD 2.0 stopped after a successful drain, " +
                    "DSE not started.");
        out.println(validity(report));
        out.println("Host: " + report.hostname + "; data center: " +
                    (report.dataCenter == null ? "unknown" : report.dataCenter + " (" + report.dataCenterSource + ')') +
                    (report.singleDataCenter == null ? "; " + nodesSource + " do not tell whether the cluster has " +
                                                       "one data center"
                     : report.singleDataCenter ? "; one data center in " + nodesSource
                     : "; several data centers in " + nodesSource));
        out.println("Data directories: " + String.join(", ", report.dataDirectories) +
                    (report.defaultsAssumed.isEmpty() ? ""
                                                      : " (DSE's defaults assumed: " +
                                                        String.join(", ", report.defaultsAssumed) + ')'));
        out.println("Snapshot: " + report.snapshot + "; schema read from: " + String.join(", ", report.schemas));
        out.println("system.paxos directories read:");
        for (PaxosRollbackReport.Directory directory : report.directories)
            out.println("  " + directory.source + ": " + directory.path + " (" + describe(directory) + ')');
        if (report.directories.isEmpty())
            out.println("  none");
        out.println("system.paxos sstables read, each on its own (" + report.rowsRead + " rows):");
        for (PaxosRollbackReport.SSTable sstable : report.sstables)
        {
            String content = sstable.error != null ? ", unreadable: " + sstable.error
                                                   : ", " + sstable.rows + " rows, " + sstable.rowsListed + " listed";
            out.println("  " + sstable.source + ": " + sstable.path + " (" + sstable.format + content + ')');
        }
        if (report.sstables.isEmpty())
            out.println("  none");
        out.println();

        Map<Action, Integer> counts = new TreeMap<>();
        for (PaxosRollbackReport.Partition partition : report.partitions)
            for (PaxosRollbackReport.Read read : partition.reads)
                counts.merge(read.action, 1, Integer::sum);
        out.println("Result: " + report.result + " (" + report.partitions.size() + " partitions listed; reads " +
                    "listed: " + readAt(report, SERIAL).size() + " at SERIAL, " +
                    readAt(report, LOCAL_SERIAL).size() + " at LOCAL_SERIAL, " +
                    counts.getOrDefault(Action.AFTER_START, 0) + " after DSE starts; " +
                    counts.getOrDefault(Action.SKIPPED, 0) + " need no read, " +
                    counts.getOrDefault(Action.CANNOT_PROTECT, 0) + " cannot be protected, " +
                    counts.getOrDefault(Action.CHOOSE, 0) + " need their serial consistency, " +
                    counts.getOrDefault(Action.MANUAL, 0) + " to handle by hand)");
        for (String problem : report.problems)
            out.println("  PROBLEM: " + problem);

        if (report.partitions.size() > PRINTED_PARTITIONS)
        {
            printTableCounts(report, out);
            // those decided partition by partition are in no cqlsh file: printed whatever their number; the serial
            // consistency of CHOOSE is given by keyspace, so their counts are enough
            List<PaxosRollbackReport.Partition> byPartition = new ArrayList<>();
            for (PaxosRollbackReport.Partition partition : report.partitions)
                if (decidedByPartition(partition))
                    byPartition.add(partition);
            if (!byPartition.isEmpty())
            {
                out.println();
                out.println("Partitions decided one by one, by table (what to do, then the rows listed):");
                printPartitions(byPartition, out);
            }
        }
        else if (!report.partitions.isEmpty())
        {
            out.println();
            out.println("Partitions listed, by table (what to do, then the rows listed):");
            printPartitions(report.partitions, out);
        }
        if (counts.containsKey(Action.CANNOT_PROTECT))
        {
            out.println();
            out.println("WARNING: some open rounds cannot be protected (replication factor 1): the Paxos state of " +
                        "the upgrade of those partitions is lost at the rollback.");
        }
        out.println();
        int serial = readAt(report, SERIAL).size();
        int localSerial = readAt(report, LOCAL_SERIAL).size();
        int afterStart = readAfterStart(report, SERIAL).size() + readAfterStart(report, LOCAL_SERIAL).size();
        if (serial + localSerial + afterStart > 0)
        {
            out.println(QUORUM_CAVEAT.substring("-- ".length(), QUORUM_CAVEAT.length() - 1));
            if (report.singleDataCenter == null)
                out.println(NODE_COUNTS_UNKNOWN.substring("-- ".length(), NODE_COUNTS_UNKNOWN.length() - 1));
        }
        if (report.cqlFile != null)
        {
            out.println("cqlsh input written to " + report.cqlFile + " (" + count(serial, "read", "reads") +
                        " at SERIAL) and " + report.cqlLocalSerialFile + " (" +
                        count(localSerial, "read", "reads") + " at LOCAL_SERIAL): run them as their headers say, " +
                        "before DSE starts.");
            if (afterStart > 0)
                out.println("cqlsh input written to " + report.cqlAfterStartFile + " (" +
                            count(afterStart, "read", "reads") + ", through this node): run it once DSE runs on " +
                            "this node, before another replica of its keyspaces is rolled back.");
        }
        else if (serial + localSerial + afterStart > PRINTED_READS)
        {
            out.println(count(serial + localSerial + afterStart, "read is", "reads are") + " listed, too many to " +
                        "print: --cql <file> writes them to files.");
        }
        else
        {
            out.println("cqlsh input of the SERIAL reads (--cql <file> writes it to a file):");
            writeCql(report, SERIAL, out);
            out.println();
            out.println("cqlsh input of the LOCAL_SERIAL reads (written to a second file with --cql):");
            writeCql(report, LOCAL_SERIAL, out);
            out.println();
            out.println("cqlsh input of the reads once DSE runs on this node (written to a third file with --cql):");
            writeCqlAfterStart(report, out);
        }
    }

    /** Prints partitions one by one, grouped by table, with their reads and the rows listed. */
    private static void printPartitions(List<PaxosRollbackReport.Partition> partitions, PrintStream out)
    {
        String table = null;
        List<PaxosRollbackReport.Read> tableReads = List.of();
        for (PaxosRollbackReport.Partition partition : partitions)
        {
            String name = partition.keyspace == null ? "table " + partition.cfId + " (in no schema read)"
                                                      : partition.keyspace + '.' + partition.table;
            if (!name.equals(table))
            {
                // the reads of a table are those of all its partitions but those to handle by hand
                table = name;
                out.println("  " + name);
                tableReads = hasManualRead(partition) ? List.of() : partition.reads;
                for (PaxosRollbackReport.Read read : tableReads)
                    out.println("    " + describe(read));
            }
            boolean asTable = sameReads(partition.reads, tableReads);
            List<String> reads = new ArrayList<>();
            for (PaxosRollbackReport.Read read : partition.reads)
                reads.add(asTable ? actionName(read) : describe(read));
            out.println("    " + (partition.where != null ? partition.where : "row_key 0x" + partition.rowKey) +
                        ": " + String.join("; ", reads));
            for (String note : partition.notes)
                out.println("      note: " + note);
            for (PaxosRollbackReport.ListedRow row : partition.rowsListed)
            {
                String writer = row.source + ", " + row.sstable + ", written by " + row.writtenBy +
                                (row.version == null ? "" : " (version " + row.version + ')');
                if (Boolean.TRUE.equals(row.commitNotInSnapshot))
                    out.println("      commit in " + writer + ": " + row.mostRecentCommitAt +
                                ", which the snapshot does not hold" + (row.note == null ? "" : "; " + row.note));
                else
                    out.println("      open in " + writer + ": " +
                                (Boolean.TRUE.equals(row.emptyProposal) ? "empty proposal " : "proposal ") +
                                row.proposalBallot +
                                (row.mostRecentCommitAt == null ? ", no commit"
                                                                : " after commit " + row.mostRecentCommitAt) +
                                (row.note == null ? "" : "; " + row.note));
            }
        }
    }

    /** Whether a read of the partition is left to the operator for that partition: no cqlsh file holds it. */
    private static boolean decidedByPartition(PaxosRollbackReport.Partition partition)
    {
        for (PaxosRollbackReport.Read read : partition.reads)
            if (read.action == Action.MANUAL || read.action == Action.CANNOT_PROTECT)
                return true;
        return false;
    }

    /** The partitions listed, counted by table and by what to do. */
    private static void printTableCounts(PaxosRollbackReport report, PrintStream out)
    {
        Map<String, Map<String, Integer>> byTable = new TreeMap<>();
        for (PaxosRollbackReport.Partition partition : report.partitions)
        {
            String name = partition.keyspace == null ? "table " + partition.cfId + " (in no schema read)"
                                                     : partition.keyspace + '.' + partition.table;
            Map<String, Integer> actions = byTable.computeIfAbsent(name, n -> new TreeMap<>());
            for (PaxosRollbackReport.Read read : partition.reads)
                actions.merge(actionName(read), 1, Integer::sum);
        }
        out.println();
        out.println("Partitions listed, counted by table (" + report.partitions.size() + " partitions, more than " +
                    PRINTED_PARTITIONS + "; the JSON report of --json lists each one):");
        for (Map.Entry<String, Map<String, Integer>> table : byTable.entrySet())
        {
            List<String> actions = new ArrayList<>();
            table.getValue().forEach((action, n) -> actions.add(action + ": " + n));
            out.println("  " + table.getKey() + ": " + String.join(", ", actions));
        }
    }

    private static boolean hasManualRead(PaxosRollbackReport.Partition partition)
    {
        for (PaxosRollbackReport.Read read : partition.reads)
            if (read.action == Action.MANUAL)
                return true;
        return false;
    }
}
