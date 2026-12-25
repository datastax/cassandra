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

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.CRC32;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Splitter;
import com.google.common.base.Throwables;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SSTableIdFactory;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence;
import org.apache.cassandra.schema.Dse51ColumnTypes;
import org.apache.cassandra.service.DseNonCoreTraces;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.tools.dsepreflight.Finding.blocking;
import static org.apache.cassandra.tools.dsepreflight.Finding.info;
import static org.apache.cassandra.tools.dsepreflight.Finding.warning;
import static org.apache.cassandra.tools.dsepreflight.NodeLayout.get;
import static org.apache.cassandra.tools.dsepreflight.NodeLayout.getString;
import static org.apache.cassandra.tools.dsepreflight.NodeLayout.isTrue;

/**
 * The preflight inspection of one DSE node: reads its files ({@link NodeLayout}), runs every check and fills the
 * {@link NodeReport}. Nothing is written: the files are opened for reading only, the sstables without validation (see
 * {@link DseTableReader}), and the directories are only listed. A DSE 6 node records its identity in
 * {@code nodes/local} and {@code nodes/peers}, a DSE 5.1 node in {@code system.local} and {@code system.peers}; the
 * releases also differ in their sstable, commit log and hints file versions, and DSE 5.1 has Thrift and
 * {@code jvm.options}.
 */
final class NodeInspector
{
    /** The most items a finding lists; the others are counted. */
    static final int LISTED = 100;
    /** DSE's commit log version, the one an upgraded node replays (6.8 and 6.9 write the same). */
    static final int DSE_COMMITLOG_VERSION = CommitLogDescriptor.VERSION_DSE_68;
    /** The commit log version HCD 2.0 writes in the DSE 6 modes, which DSE 6 replays after a rollback. */
    static final int DSE6_MODE_COMMITLOG_VERSION = CommitLogDescriptor.VERSION_30;
    /** The version in the name of the hints files HCD 2.0 writes in the DSE modes, which DSE delivers. */
    static final String DSE_MODE_HINTS_VERSION = "1";
    /** A hints file: {@code <host id>-<timestamp>-<version>.hints}; DSE writes {@code v1}, this software a number. */
    static final Pattern HINTS_FILE = Pattern.compile("([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})" +
                                                      "-(\\d+)-(v?)(\\d+)\\.hints");
    static final Pattern COMMITLOG_FILE = Pattern.compile("CommitLog-(\\d+)-(\\d+)\\.log");
    /** The only DSE authentication scheme and role management mode HCD 2.0 has. */
    static final String INTERNAL = "internal";
    static final String DSE_CLASS_PREFIX = "com.datastax.bdp.";
    static final String GOSSIPING_PROPERTY_FILE_SNITCH = "GossipingPropertyFileSnitch";
    static final String DSE_SIMPLE_SNITCH = "DseSimpleSnitch";
    static final String DSE_DELEGATE_SNITCH = "DseDelegateSnitch";
    /** The EC2 snitches: DSE has no {@code ec2_naming_scheme} and always uses the legacy names. */
    static final Set<String> EC2_SNITCHES = Set.of("Ec2Snitch", "Ec2MultiRegionSnitch");
    static final String LOCATOR_PACKAGE = "org.apache.cassandra.locator.";
    /** The major version of HCD 2.0's releases, for a build whose release is not known (no version.properties). */
    static final int HCD_20_MAJOR = 5;
    /** The longest parameters the header of a DSE hints file is taken to hold; a longer length is a damaged header. */
    static final int MAX_HINTS_PARAMETERS_BYTES = 64 * 1024;
    /** The tables DSE encrypts while system_info_encryption is enabled in dse.yaml. */
    static final List<String> SYSTEM_INFO_ENCRYPTED_TABLES =
        List.of("system.batches", "system.paxos",
                "system_backups.backup_configurations", "system_backups.backup_stores");
    /** The commit log version of DSE 5.1, the one a node in {@code DSE_5_1} replays. */
    static final int DSE51_COMMITLOG_VERSION = CommitLogDescriptor.VERSION_30;
    /** The version in the name of DSE 5.1's hints files, {@code <host id>-<timestamp>-1.hints}. */
    static final String DSE51_HINTS_VERSION = "1";
    /**
     * The first patch release of each DSE line the upgrade accepts: the {@code nodetool scrub} of DSE 5.1 before 5.1.24
     * can reset the deletion time of tombstones, and DSE 6.8 before 6.8.63 and 6.9 before 6.9.19 can deadlock at
     * shutdown while pulling the schema from a node of another release, as in the mixed phase.
     */
    static final int DSE51_FIRST_PATCH = 24;
    static final int DSE68_FIRST_PATCH = 63;
    static final int DSE69_FIRST_PATCH = 19;
    /** The patch release of each DSE line recommended before the upgrade; an earlier one warns. */
    static final int DSE51_RECOMMENDED_PATCH = 51;
    static final int DSE68_RECOMMENDED_PATCH = 65;
    static final int DSE69_RECOMMENDED_PATCH = 26;
    /** The JVM options DSE 5.1 must not run with set to true: HCD 2.0 refuses their dialect and gossip state. */
    static final List<String> REFUSED_JVM_PROPERTIES = List.of("cassandra.force_3_0_protocol_version",
                                                               "enable-old-dse-state");
    private final NodeLayout layout;
    /** whether the node is a DSE 5.1 node */
    private final boolean dse51;
    private final String localSource;
    private final String peersSource;
    private final NodeReport report = new NodeReport();
    private final List<Finding> findings = report.findings;

    @Nullable
    private NodesEntry local;
    private List<NodesEntry> peers = List.of();
    /** whether nodes/peers could be read, a missing file read as no peer */
    private boolean peersRead;
    /** whether nodes/peers is missing, read as a single node with a data center */
    private boolean peersFileMissing;
    @Nullable
    private CassandraVersion localRelease;
    /** the {@code -D} options of DSE 5.1's {@code jvm.options}, null when it could not be read */
    @Nullable
    private Map<String, String> jvmProperties;
    /** why {@code jvm.options} could not be read */
    @Nullable
    private String jvmOptionsUnreadable;
    private final Map<String, Long> liveBytesByDataDirectory = new LinkedHashMap<>();
    /** the listings of the table directories the data directory scan made */
    private final List<TableListing> tableListings = new ArrayList<>();
    /** the tables the schema still encrypts, which the schema check lists ({@link SchemaInspector#encryptedTables}) */
    private Set<String> schemaEncryptedTables = Set.of();
    /** DSE 5.1: the columns of each table that has dropped columns */
    private final Map<String, Set<String>> columnsOfTablesWithDroppedColumns = new TreeMap<>();

    /** The {@code -Data.db} files of a table directory, and whether its transaction logs could be used to list them. */
    static final class TableListing
    {
        final String table;
        final File directory;
        final List<File> dataFiles;
        final boolean throughLogs;

        TableListing(String table, File directory, List<File> dataFiles, boolean throughLogs)
        {
            this.table = table;
            this.directory = directory;
            this.dataFiles = dataFiles;
            this.throughLogs = throughLogs;
        }
    }

    NodeInspector(NodeLayout layout, boolean dse51)
    {
        this.layout = layout;
        this.dse51 = dse51;
        localSource = dse51 ? "system.local" : "nodes/local";
        peersSource = dse51 ? "system.peers" : "nodes/peers";
    }

    NodeReport inspect(String hostname)
    {
        report.softwareVersion = FBUtilities.getReleaseVersionString();
        report.generatedAt = FBUtilities.now().toString();
        report.hostname = hostname;
        report.source = dse51 ? NodeReport.DSE_51 : "DSE 6";
        guarded("the inputs", this::recordInputs);
        String snitch = dseSnitch();
        boolean rackdcUsed = snitch != null && (snitch.endsWith(GOSSIPING_PROPERTY_FILE_SNITCH) || isEc2Snitch(snitch));
        boolean simpleSnitch = !dse51 && getString(layout.cassandraConf, "endpoint_snitch") == null &&
                               !layout.unreadable.containsKey(NodeLayout.CASSANDRA_YAML);
        String rackdcReader = snitch != null ? snitch : simpleSnitch ? DSE_SIMPLE_SNITCH : null;
        layout.unreadable.forEach((what, why) -> {
            if (!what.equals(NodeLayout.RACKDC))
                findings.add(blocking("UNREADABLE_INPUT", cannotRead(what) + why));
            else if (rackdcUsed)
                findings.add(warning("UNREADABLE_INPUT", cannotRead(what) + why + ", which the snitch " + snitch +
                                                         " reads"));
            else if (rackdcReader == null)
                findings.add(info("UNREADABLE_INPUT", cannotRead(what) + why +
                                                      ", the snitch DSE runs with is not known"));
            else
                findings.add(info("UNREADABLE_INPUT", cannotRead(what) + why + ", which the snitch " + rackdcReader +
                                                      " does not read"));
        });
        List<String> assumed = new ArrayList<>();
        for (String directory : layout.defaultsAssumed)
            if (!dse51 || !directory.startsWith("metadata_directory:")) // DSE 5.1 has none
                assumed.add(directory);
        String relativeCdc = layout.relativeCdcDirectoryOfAdvancedReplication(dse51);
        if (relativeCdc != null)
        {
            List<Path> advrep = layout.defaultAdvancedReplicationDirectories(dse51);
            assumed.add("advanced_replication_directory (relative cdc_raw_directory " + relativeCdc + "): " +
                        (advrep.size() == 1 ? advrep.get(0) : advrep.get(0) + " or " + advrep.get(1)));
        }
        if (!assumed.isEmpty())
            findings.add(info("DEFAULTS_ASSUMED", "DSE's cassandra.yaml does not set these directories, DSE's " +
                                                  "defaults are assumed: " + list(assumed)));

        guarded(localSource + " and " + peersSource, this::inspectNodesFiles);
        if (dse51)
            readJvmOptions();
        guarded("cassandra.yaml and dse.yaml", this::inspectConfiguration);
        if (dse51)
            guarded(NodeLayout.JVM_OPTIONS, this::inspectJvmOptions);
        inspectSchema();
        guarded("the data directories", this::inspectDataDirectories);
        guarded("the compressors of the sstables", this::inspectEncryptedSSTables);
        if (dse51)
            guarded("the sstables of tables with dropped columns",
                    this::inspectSSTablesNamingDroppedColumns);
        guarded("the hints directory", this::inspectHints);
        guarded("the commit log directory", this::inspectCommitLog);
        String readTables = (dse51 ? "system.local, system.peers, " : "") + "system_schema and system_auth are";
        findings.add(info("SSTABLES_ONLY",
                          readTables + " read from their sstables, without what DSE has not flushed"));
        guarded("the metadata directory", this::inspectMetadataDirectory);

        findings.sort(Comparator.comparing(f -> f.severity));
        report.result = report.resultOfFindings();
        return report;
    }

    private void inspectSchema()
    {
        SchemaInspector schema = new SchemaInspector(dse51, layout.dataDirectories, dsefsKeyspace(), partitioner(),
                                                     isTrue(get(layout.dseConf, "system_info_encryption", "enabled")),
                                                     nodesByDataCenter(),
                                                     nodesWithoutDataCenter(), local != null && peersRead, findings);
        guarded("the schema", schema::inspect);
        schemaEncryptedTables = schema.encryptedTables;
        columnsOfTablesWithDroppedColumns.putAll(schema.columnsOfTablesWithDroppedColumns);
        guarded("the access controls", schema::checkAccessControls);
        if (schema.schemaRead)
        {
            Map<String, Object> summary = new LinkedHashMap<>();
            summary.put("keyspaces", schema.keyspaceCount);
            summary.put("tables", schema.tableCount);
            summary.put("views", schema.viewCount);
            summary.put("keyspace_names", schema.keyspaceNames());
            report.inputs.put("schema", summary);
        }
    }

    /** An unexpected error is a blocking finding: the other parts still run and the node is never ready unchecked. */
    private void guarded(String what, Runnable part)
    {
        try
        {
            part.run();
        }
        catch (RuntimeException | AssertionError e)
        {
            findings.add(blocking("INSPECTION_ERROR", "the inspection of " + what + " failed: " + e));
        }
    }

    /**
     * The start of the message of an {@code UNREADABLE_INPUT} finding for the input {@code what} ({@link NodeLayout}'s
     * names, such as {@link NodeLayout#CASSANDRA_YAML}).
     */
    static String cannotRead(String what)
    {
        return "cannot read " + what + ": ";
    }

    private void recordInputs()
    {
        report.inputs.put("dse_home", layout.dseHome == null ? null : layout.dseHome.toString());
        report.inputs.put("cassandra_yaml", layout.cassandraYaml.toString());
        report.inputs.put("dse_yaml", layout.dseYaml.toString());
        report.inputs.put("cassandra_rackdc_properties", layout.rackdc.toString());
        List<String> data = new ArrayList<>();
        layout.dataDirectories.forEach(d -> data.add(d.toString()));
        report.inputs.put("data_file_directories", data);
        report.inputs.put("metadata_directory", layout.metadataDirectory.toString());
        report.inputs.put("commitlog_directory", layout.commitLogDirectory.toString());
        report.inputs.put("hints_directory", layout.hintsDirectory.toString());
        if (dse51)
            report.inputs.put("jvm_options", layout.jvmOptions.toString());
    }

    // ---- nodes/local, nodes/peers, releases, workloads ----

    /**
     * Why a nodes file is not read while its {@code .old} copy is left: DSE writes one during a rewrite, so a run on a
     * running DSE node may catch it.
     */
    private static String oldFileLeft(Path nodes, String file)
    {
        return "a nodes/" + file + ".old is left in " + nodes + ": a rewrite in progress or interrupted; run the " +
               "tool again, and if it persists with DSE stopped, start DSE once";
    }

    private void inspectNodesFiles()
    {
        if (dse51)
            readSystemTables();
        else
            readNodesFiles();
        String installed = null;
        try
        {
            installed = layout.installedDseVersion();
            if (installed == null && local != null && layout.dseHome != null)
                findings.add(warning("INSTALLED_RELEASE_UNKNOWN", "no ds_version.txt in " + layout.dseHome));
            else if (installed == null && local != null)
                findings.add(warning("INSTALLED_RELEASE_UNKNOWN", "no DSE installation found (" +
                                                                  noInstallationPlaces() + ')'));
        }
        catch (IOException e)
        {
            findings.add(warning("INSTALLED_RELEASE_UNKNOWN", "cannot read ds_version.txt: " + e.getMessage()));
        }
        report.node.installedDseVersion = installed;

        if (local != null)
        {
            report.node.hostId = string(local.hostId);
            report.node.broadcastAddress = address(local.broadcastAddress);
            report.node.listenAddress = address(local.listenAddress);
            report.node.clusterName = local.clusterName;
            report.node.dataCenter = local.dataCenter;
            report.node.rack = local.rack;
            report.node.releaseVersion = local.releaseVersion;
            report.node.dseVersion = local.dseVersion;
            report.node.schemaVersion = string(local.schemaVersion);
            checkLocalRelease(installed);
            List<String> nonCore = DseNonCoreTraces.nonCore(local.workloads());
            if (!nonCore.isEmpty())
                findings.add(blocking("NON_CORE_WORKLOAD", "this node (" + localSource + ") records DSE workloads " +
                                                           "other than Cassandra: " + String.join(", ", nonCore)));
        }
        checkPeers();
    }

    private void readNodesFiles()
    {
        Path nodes = layout.metadataDirectory.toPath().resolve("nodes");
        // DSE, and the import of HCD 2.0, put a nodes/local.old or nodes/peers.old back in place of the file
        if (Files.exists(nodes.resolve("local.old")))
        {
            findings.add(blocking("UNREADABLE_INPUT", cannotRead("nodes/local") + oldFileLeft(nodes, "local")));
        }
        else
        {
            try
            {
                local = NodesEntry.readLocal(nodes);
                if (local == null)
                    findings.add(blocking("NOT_A_DSE_NODE", "no nodes/local in " + nodes));
            }
            catch (RuntimeException e)
            {
                findings.add(blocking("UNREADABLE_INPUT", cannotRead("nodes/local") + e.getMessage()));
            }
        }
        if (Files.exists(nodes.resolve("peers.old")))
        {
            findings.add(blocking("UNREADABLE_INPUT", cannotRead("nodes/peers") + oldFileLeft(nodes, "peers")));
        }
        else
        {
            try
            {
                peers = NodesEntry.readPeers(nodes);
                peersRead = true;
                // a DSE 6.9.26 node that never had a peer writes no nodes/peers; uncounted without a local data center
                peersFileMissing = !Files.exists(nodes.resolve("peers")) && local != null && local.dataCenter != null;
                if (peersFileMissing)
                    findings.add(info("NO_PEERS_FILE",
                                      "no nodes/peers in " + nodes + ": this node is counted as a single node"));
            }
            catch (RuntimeException e)
            {
                findings.add(blocking("UNREADABLE_INPUT", cannotRead("nodes/peers") + e.getMessage()));
            }
        }
    }

    private void readSystemTables()
    {
        try
        {
            List<NodesEntry> rows = NodesEntry.readSystemTable(layout.dataDirectories, null, false);
            local = rows.isEmpty() ? null : rows.get(0);
            if (local == null)
                findings.add(blocking("NOT_A_DSE_NODE", "no row of system.local in " + layout.dataDirectories));
        }
        catch (IOException | RuntimeException e)
        {
            findings.add(blocking("UNREADABLE_INPUT", cannotRead("system.local") + rootCause(e)));
        }
        try
        {
            peers = NodesEntry.readSystemTable(layout.dataDirectories, null, true);
            peersRead = true;
            if (peers.isEmpty() && local != null)
                findings.add(info("NO_PEERS", "system.peers records no peer: this node is counted as a single node"));
        }
        catch (IOException | RuntimeException e)
        {
            findings.add(blocking("UNREADABLE_INPUT", cannotRead("system.peers") + rootCause(e)));
        }
    }

    /**
     * The storage compatibility mode of a node upgraded from the DSE 6 release {@code release}: {@code DSE_6_8} or
     * {@code DSE_6_9}, or null for any other release.
     */
    @Nullable
    static StorageCompatibilityMode dse6StorageMode(@Nullable CassandraVersion release)
    {
        int[] minorAndPatch = DseCompat.dse6MinorAndPatch(release);
        if (minorAndPatch == null)
            return null;
        return minorAndPatch[0] == 8 ? StorageCompatibilityMode.DSE_6_8
                                     : minorAndPatch[0] == 9 ? StorageCompatibilityMode.DSE_6_9 : null;
    }

    /**
     * The first release of its DSE line the upgrade accepts ({@link #DSE51_FIRST_PATCH}), {@code <line>.<patch>}, when
     * {@code release} and {@code dseVersion} record an earlier one of DSE 5.1, 6.8 or 6.9; null otherwise.
     */
    @Nullable
    private String requiredRelease(@Nullable String release, @Nullable String dseVersion)
    {
        return earlierThan(release, dseVersion, DSE51_FIRST_PATCH, DSE68_FIRST_PATCH, DSE69_FIRST_PATCH);
    }

    /**
     * The release of its DSE line recommended before the upgrade ({@link #DSE51_RECOMMENDED_PATCH}),
     * {@code <line>.<patch>}, when {@code release} and {@code dseVersion} record an earlier one of DSE 5.1, 6.8 or
     * 6.9; null otherwise.
     */
    @Nullable
    private String recommendedRelease(@Nullable String release, @Nullable String dseVersion)
    {
        return earlierThan(release, dseVersion, DSE51_RECOMMENDED_PATCH, DSE68_RECOMMENDED_PATCH,
                           DSE69_RECOMMENDED_PATCH);
    }

    @Nullable
    private String earlierThan(@Nullable String release, @Nullable String dseVersion, int dse51Patch, int dse68Patch,
                               int dse69Patch)
    {
        if (dse51)
            return dse51Patch(release, dseVersion) < dse51Patch ? "5.1." + dse51Patch : null;
        int[] minorAndPatch = DseCompat.dse6MinorAndPatch(parse(release));
        if (minorAndPatch == null || (minorAndPatch[0] != 8 && minorAndPatch[0] != 9))
            return null;
        int patch = minorAndPatch[0] == 8 ? dse68Patch : dse69Patch;
        return minorAndPatch[1] < patch ? "6." + minorAndPatch[0] + '.' + patch : null;
    }

    /**
     * The patch release of DSE 5.1: of its {@code dse_version 5.1.<patch>} when recorded, else of its release
     * {@code 3.11.3.51<patch>}; -1 when neither gives one.
     */
    static int dse51Patch(@Nullable String release, @Nullable String dseVersion)
    {
        if (dseVersion != null)
            return DseCompat.isDse51DseVersion(dseVersion) ? Integer.parseInt(dseVersion.substring(4)) : -1;
        CassandraVersion parsed = parse(release);
        if (parsed == null || !isDse51Release(parsed))
            return -1;
        String build = Integer.toString(parsed.hotfix);
        return (build.length() == 3 || build.length() == 4) && build.startsWith("51")
               ? Integer.parseInt(build.substring(2)) : -1;
    }

    /** Why the releases before {@link #requiredRelease} are refused. */
    private String whyRequired()
    {
        return dse51 ? "the nodetool scrub of earlier releases can reset the deletion time of tombstones"
                     : "earlier releases can deadlock at shutdown while pulling the schema from another release";
    }

    private void checkLocalRelease(@Nullable String installed)
    {
        localRelease = parse(local.releaseVersion);
        StorageCompatibilityMode storageMode = dse51 ? (isDse51(local.releaseVersion, local.dseVersion)
                                                        ? StorageCompatibilityMode.DSE_5_1 : null)
                                                     : dse6StorageMode(localRelease);
        String required = storageMode == null ? null : requiredRelease(local.releaseVersion, local.dseVersion);
        report.storageCompatibilityMode = storageMode == null || required != null ? null : storageMode.name();
        String name = dse51 && local.dseVersion == null ? "DSE 5.1 (release " + local.releaseVersion + ')'
                                                        : "DSE " + dseVersionOrRelease();
        if (dse51 && storageMode == null)
            findings.add(blocking("DSE_RELEASE", "system.local records " + recorded(local) + ", not DSE 5.1"));
        else if (!dse51 && !DseCompat.isDse6ReleaseVersion(localRelease))
            findings.add(blocking("DSE_RELEASE", "nodes/local records the release " + local.releaseVersion +
                                                 ", not a DSE 6 release"));
        else if (storageMode == null)
            findings.add(blocking("DSE_RELEASE", (local.dseVersion == null ? "" : "DSE " + local.dseVersion + ' ') +
                                                 "(release " + local.releaseVersion + ") is not DSE 6.8 or 6.9"));
        else if (required != null)
            findings.add(blocking("DSE_RELEASE", name + " is before " + required + ", the first release of its line " +
                                                 "the upgrade accepts: " + whyRequired()));
        else
            findings.add(info("DSE_RELEASE", name + " is accepted"));
        String recommended = report.storageCompatibilityMode == null
                             ? null : recommendedRelease(local.releaseVersion, local.dseVersion);
        if (recommended != null)
            findings.add(warning("DSE_RELEASE", name + " is older than " + recommended + ": updating to it or a " +
                                                "later release of its line is recommended before the upgrade"));

        if (installed != null && local.dseVersion != null)
        {
            String installedRelease = installed.contains("-") ? installed.substring(0, installed.indexOf('-'))
                                                              : installed;
            if (!installedRelease.equals(local.dseVersion))
                findings.add(blocking("INSTALLED_RELEASE_MISMATCH", "the DSE installation " + layout.dseHome + " is " +
                                                                    installed + " but " + localSource +
                                                                    " records DSE " +
                                                                    local.dseVersion));
        }
    }

    /** The release and {@code dse_version} an entry records, the missing ones left out. */
    private static String recorded(NodesEntry entry)
    {
        if (entry.releaseVersion == null && entry.dseVersion == null)
            return "neither release_version nor dse_version";
        if (entry.releaseVersion == null)
            return "dse_version " + entry.dseVersion;
        return "the release " + entry.releaseVersion + (entry.dseVersion == null ? "" : " and dse_version " +
                                                                                        entry.dseVersion);
    }

    /**
     * Whether {@code release} and {@code dse_version}, either null but not both, say DSE 5.1: a release
     * {@code 3.11.3.<build>}, a {@code dse_version} {@code 5.1.<patch>}.
     */
    static boolean isDse51(@Nullable String release, @Nullable String dseVersion)
    {
        if (release == null && dseVersion == null)
            return false;
        CassandraVersion parsed = parse(release);
        return (release == null || (parsed != null && isDse51Release(parsed)))
               && (dseVersion == null || DseCompat.isDse51DseVersion(dseVersion));
    }

    /**
     * The DSE line of a recorded release, whose patch releases share a storage compatibility mode: DSE 5.1's
     * {@code 3.11.3.x}, DSE 6.8's {@code 4.0.0.68<n>} or 6.9's {@code 4.0.0.69<n>}; null for any other release.
     */
    @Nullable
    static StorageCompatibilityMode dseLine(@Nullable CassandraVersion release)
    {
        if (release != null && isDse51Release(release))
            return StorageCompatibilityMode.DSE_5_1;
        return dse6StorageMode(release);
    }

    /** Whether a recorded release is of the source release: DSE 6's {@code 4.0.0.x}, DSE 5.1's {@code 3.11.3.x}. */
    private boolean isSourceRelease(CassandraVersion release)
    {
        return dse51 ? isDse51Release(release) : DseCompat.isDse6ReleaseVersion(release);
    }

    /** Whether a recorded release is DSE 5.1's {@code 3.11.3.x}. */
    static boolean isDse51Release(CassandraVersion release)
    {
        return release.major == 3 && release.minor == 11 && release.patch == 3 && release.hotfix >= 0;
    }

    /** The places looked in for a DSE installation, for the finding that none was found. */
    private static String noInstallationPlaces()
    {
        StringBuilder places = new StringBuilder();
        for (Path home : NodeLayout.DSE_HOMES)
            places.append(home).append(", ");
        return places.append("DSE_HOME").toString();
    }

    private String dseVersionOrRelease()
    {
        return local.dseVersion != null ? local.dseVersion : "release " + local.releaseVersion;
    }

    private void checkPeers()
    {
        List<String> otherLines = new ArrayList<>();
        List<String> otherPatchReleases = new ArrayList<>();
        List<String> beforeRequired = new ArrayList<>();
        List<String> beforeRecommended = new ArrayList<>();
        List<String> upgraded = new ArrayList<>();
        List<String> notSource = new ArrayList<>();
        List<String> unknown = new ArrayList<>();
        for (NodesEntry peer : peers)
        {
            InetAddress peerAddress = peer.address();
            NodeReport.Peer entry = new NodeReport.Peer();
            entry.address = peerAddress == null ? null : peerAddress.getHostAddress();
            String address = entry.address == null ? "(no address)" : entry.address;
            entry.hostId = string(peer.hostId);
            entry.dataCenter = peer.dataCenter;
            entry.rack = peer.rack;
            entry.releaseVersion = peer.releaseVersion;
            entry.dseVersion = peer.dseVersion;
            entry.schemaVersion = string(peer.schemaVersion);
            CassandraVersion release = parse(peer.releaseVersion);
            if (peer.releaseVersion == null && dse51 && peer.dseVersion != null)
            {
                if (!isDse51(null, peer.dseVersion))
                    otherLines.add(address + " (DSE " + peer.dseVersion + ')');
                else if (requiredRelease(null, peer.dseVersion) != null)
                    beforeRequired.add(address + " (DSE " + peer.dseVersion + ')');
                else
                {
                    if (recommendedRelease(null, peer.dseVersion) != null)
                        beforeRecommended.add(address + " (DSE " + peer.dseVersion + ')');
                    if (otherDseVersion(peer))
                        otherPatchReleases.add(address + " (DSE " + peer.dseVersion + ')');
                }
            }
            else if (release == null)
            {
                unknown.add(peer.releaseVersion == null ? address
                                                        : address + " (release \"" + peer.releaseVersion + "\")");
            }
            else if (isUpgradedRelease(release))
            {
                entry.upgraded = true;
                upgraded.add(address + " (release " + peer.releaseVersion + ')');
            }
            else if (!isSourceRelease(release))
            {
                notSource.add(address + " (release " + peer.releaseVersion + ')');
            }
            else if (dse51 ? !isDse51(peer.releaseVersion, peer.dseVersion)
                           : localRelease != null && dseLine(release) != dseLine(localRelease))
            {
                otherLines.add(describe(address, peer));
            }
            else if (requiredRelease(peer.releaseVersion, peer.dseVersion) != null)
            {
                beforeRequired.add(describe(address, peer));
            }
            else
            {
                if (recommendedRelease(peer.releaseVersion, peer.dseVersion) != null)
                    beforeRecommended.add(describe(address, peer));
                if ((localRelease != null && !release.equals(localRelease)) || otherDseVersion(peer))
                    otherPatchReleases.add(describe(address, peer));
            }
            report.peers.add(entry);
            List<String> nonCore = DseNonCoreTraces.nonCore(peer.workloads());
            if (!nonCore.isEmpty())
                findings.add(blocking("NON_CORE_WORKLOAD", "peer " + address + " (" + peersSource + ") records DSE " +
                                                           "workloads other than Cassandra: " +
                                                           String.join(", ", nonCore)));
        }
        String thisRelease = local == null || local.releaseVersion == null ? "an unknown release"
                                                                           : local.releaseVersion;
        if (!otherLines.isEmpty())
            findings.add(blocking("MIXED_RELEASES", "this node runs " + thisRelease + ", peers (" +
                                                    peersSource + ") of another DSE line: " + list(otherLines)));
        if (!beforeRequired.isEmpty())
        {
            String first = dse51 ? "5.1." + DSE51_FIRST_PATCH
                                 : "6.8." + DSE68_FIRST_PATCH + ", 6.9." + DSE69_FIRST_PATCH;
            findings.add(blocking("MIXED_RELEASES", "peers (" + peersSource + ") of a release before the first of " +
                                                    "its line the upgrade accepts (" + first + "), " + whyRequired() +
                                                    ": " + list(beforeRequired)));
        }
        if (!otherPatchReleases.isEmpty())
            findings.add(warning("MIXED_RELEASES", "this node runs " + thisRelease + ", peers (" +
                                                   peersSource + ") of other patch releases of the same DSE line: " +
                                                   list(otherPatchReleases)));
        if (!beforeRecommended.isEmpty())
        {
            String recommended = dse51 ? "5.1." + DSE51_RECOMMENDED_PATCH
                                       : "6.8." + DSE68_RECOMMENDED_PATCH + ", 6.9." + DSE69_RECOMMENDED_PATCH;
            findings.add(warning("PEER_RELEASE_OLD", "peers (" + peersSource + ") older than the release of their " +
                                                     "line recommended before the upgrade (" + recommended + "): " +
                                                     list(beforeRecommended)));
        }
        if (!notSource.isEmpty())
            findings.add(blocking("PEER_RELEASE", "peers recorded with a release that is neither " + report.source +
                                                  " nor HCD 2.0: " + list(notSource)));
        if (!upgraded.isEmpty())
            findings.add(info("UPGRADED_PEERS", "peers already running HCD 2.0 (the cluster is in the mixed " +
                                                "phase): " + list(upgraded)));
        if (!unknown.isEmpty())
            findings.add(warning("PEER_RELEASE_UNKNOWN", "peers whose release " + peersSource + " does not record " +
                                                         "or that is not a version: " + list(unknown)));
    }

    /** Whether this node and {@code peer} both record a {@code dse_version}, and different ones. */
    private boolean otherDseVersion(NodesEntry peer)
    {
        return peer.dseVersion != null && local != null && local.dseVersion != null &&
               !peer.dseVersion.equals(local.dseVersion);
    }

    /** A peer and the release it is recorded with, for the findings of other releases. */
    private static String describe(String address, NodesEntry peer)
    {
        return address + ' ' + peer.releaseVersion + (peer.dseVersion == null ? "" : " (DSE " + peer.dseVersion + ')');
    }

    /**
     * The nodes of each data center, this node included, as {@code nodes/local} and {@code nodes/peers} record them; a
     * node whose data center is not recorded is not counted.
     */
    private Map<String, Integer> nodesByDataCenter()
    {
        Map<String, Integer> nodes = new TreeMap<>();
        if (local != null && local.dataCenter != null)
            nodes.merge(local.dataCenter, 1, Integer::sum);
        for (NodesEntry peer : peers)
            if (peer.dataCenter != null)
                nodes.merge(peer.dataCenter, 1, Integer::sum);
        return nodes;
    }

    /** The nodes of {@code nodes/local} and {@code nodes/peers} without a data center. */
    private int nodesWithoutDataCenter()
    {
        int nodes = local != null && local.dataCenter == null ? 1 : 0;
        for (NodesEntry peer : peers)
            if (peer.dataCenter == null)
                nodes++;
        return nodes;
    }

    // ---- cassandra.yaml and dse.yaml ----

    private void inspectConfiguration()
    {
        Map<String, Object> yaml = layout.cassandraConf;
        Map<String, Object> dse = layout.dseConf;

        report.node.storagePort = getString(yaml, "storage_port");
        report.node.sslStoragePort = getString(yaml, "ssl_storage_port");
        String encryption = getString(yaml, serverEncryptionOptions(yaml), "internode_encryption");
        report.node.internodeEncryption = encryption == null ? null : encryption.trim();
        Object nodesync = get(yaml, "nodesync", "enabled");
        boolean nodesyncDisabledInYaml = nodesync != null && NodeLayout.isFalse(nodesync);
        if (!dse51 && !yaml.isEmpty() && !nodesyncDisabledInYaml)
            findings.add(warning("NODESYNC", nodesync == null ? "DSE's cassandra.yaml does not set nodesync.enabled"
                                                              : "DSE's cassandra.yaml sets nodesync.enabled: " +
                                                                nodesync));

        if (!yaml.isEmpty())
            checkAuthentication(yaml, dse);
        // DSE 5.1: HCD 2.0 refuses restricted tables and rows/ grants, not the setting
        String rlac = "authorization_options.allow_row_level_security is true in dse.yaml";
        if (isTrue(get(dse, "authorization_options", "allow_row_level_security")))
            findings.add(dse51 ? warning("ROW_LEVEL_ACCESS", rlac) : blocking("ROW_LEVEL_ACCESS", rlac));
        if (!dse51 && isTrue(get(yaml, "system_keyspaces_filtering")))
            findings.add(info("SYSTEM_KEYSPACES_FILTERING", "system_keyspaces_filtering is true in DSE's cassandra.yaml"));
        checkSnitch(yaml, dse);
        if (dse51)
            checkNativePorts(yaml);
        else
            checkInternodeTls(yaml);
        String partitioner = getString(yaml, "partitioner");
        if (partitioner != null)
        {
            try
            {
                FBUtilities.newPartitioner(partitioner);
            }
            catch (RuntimeException e)
            {
                findings.add(blocking("UNLOADABLE_CLASS", "the partitioner " + partitioner + " is not in HCD 2.0: " +
                                                          e.getMessage()));
            }
        }
        if (isTrue(get(yaml, "transparent_data_encryption_options", "enabled")))
            findings.add(blocking("TDE_COMMITLOG",
                                  "transparent_data_encryption_options.enabled is true in DSE's cassandra.yaml"));
        Object hintsCompression = yaml.get("hints_compression");
        if (isSetValue(hintsCompression))
            findings.add(blocking("HINTS_COMPRESSION", "DSE's cassandra.yaml sets hints_compression (" +
                                                       compressorOf(hintsCompression) + ')'));

        String advrepDirectory = getString(dse, "advanced_replication_options", "advanced_replication_directory");
        List<Path> advrep = advrepDirectory == null || advrepDirectory.trim().isEmpty()
                            ? layout.defaultAdvancedReplicationDirectories(dse51)
                            : List.of(Path.of(advrepDirectory));
        for (Path directory : advrep)
            guarded("the DSE Advanced Replication directory " + directory, () -> {
                if (nonEmptyDirectory(directory))
                    findings.add(blocking("ADVANCED_REPLICATION", "the DSE Advanced Replication directory " +
                                                                  directory + " holds files"));
            });

        if (dse.isEmpty())
            return;
        if (isTrue(get(dse, "system_info_encryption", "enabled")))
            findings.add(blocking("TDE_TABLE", "system_info_encryption.enabled is true in dse.yaml"));
        if (isTrue(get(dse, "config_encryption_active")))
            findings.add(warning("CONFIG_ENCRYPTION", "config_encryption_active is true in dse.yaml"));
        if (isTrue(get(dse, "audit_logging_options", "enabled")))
            findings.add(warning("AUDIT_LOGGING", "audit_logging_options.enabled is true in dse.yaml"));
        if (isTrue(get(dse, "advanced_replication_options", "enabled")))
            findings.add(blocking("ADVANCED_REPLICATION", "advanced_replication_options.enabled is true in dse.yaml"));
        if (isTrue(get(dse, "dsefs_options", "enabled")))
            findings.add(blocking("DSEFS", "dsefs_options.enabled is true in dse.yaml"));
        Object tiered = get(dse, "tiered_storage_options");
        if (tiered instanceof Map && !((Map<?, ?>) tiered).isEmpty())
            findings.add(blocking("TIERED_STORAGE", "dse.yaml sets tiered_storage_options " +
                                                    ((Map<?, ?>) tiered).keySet()));
        String solrDataDir = getString(dse, "solr_data_dir");
        if (solrDataDir != null && exists(solrDataDir))
            findings.add(blocking("SOLR_DATA", "the DSE Search data directory " + solrDataDir +
                                               " (solr_data_dir in dse.yaml) exists"));
    }

    /** Whether the file a setting names exists; false for a value that is no path. */
    private static boolean exists(String path)
    {
        try
        {
            return !path.isEmpty() && Files.exists(Path.of(path));
        }
        catch (InvalidPathException e)
        {
            return false;
        }
    }

    /** DSE's partitioner, {@code Murmur3Partitioner} when unset or not in this build (reported by the config check). */
    private IPartitioner partitioner()
    {
        String name = getString(layout.cassandraConf, "partitioner");
        try
        {
            return name == null ? Murmur3Partitioner.instance : FBUtilities.newPartitioner(name);
        }
        catch (RuntimeException e)
        {
            return Murmur3Partitioner.instance;
        }
    }


    /** The DSEFS keyspace named in {@code dse.yaml} when it is not DSE's default, else null. */
    @Nullable
    private String dsefsKeyspace()
    {
        String name = getString(layout.dseConf, "dsefs_options", "keyspace_name");
        return name == null || name.equals("dsefs") ? null : name;
    }

    private void checkAuthentication(Map<String, Object> yaml, Map<String, Object> dse)
    {
        String authenticator = getString(yaml, "authenticator");
        String authorizer = getString(yaml, "authorizer");
        String roleManager = getString(yaml, "role_manager");
        List<String> changes = new ArrayList<>();
        List<String> blocked = new ArrayList<>();

        if (isDseClass(authenticator))
        {
            if (authenticator.endsWith(".DseAuthenticator"))
            {
                boolean enabled = isTrue(get(dse, "authentication_options", "enabled"));
                String defaultScheme = getString(dse, "authentication_options", "default_scheme");
                List<String> schemes = new ArrayList<>();
                if (defaultScheme != null)
                    schemes.add(defaultScheme.trim().toLowerCase(Locale.ROOT));
                for (String scheme : NodeLayout.stringList(get(dse, "authentication_options", "other_schemes")))
                    if (!scheme.isEmpty())
                        schemes.add(scheme.toLowerCase(Locale.ROOT));
                Set<String> unsupported = new TreeSet<>(schemes);
                unsupported.remove(INTERNAL);
                if (enabled && !unsupported.isEmpty())
                    blocked.add("authentication_options in dse.yaml uses the schemes " + unsupported +
                                " (default_scheme " + defaultScheme + ", other_schemes " +
                                NodeLayout.stringList(get(dse, "authentication_options", "other_schemes")) + ')');
                changes.add("authenticator: " + (enabled ? "PasswordAuthenticator" : "AllowAllAuthenticator") +
                            " (was " + authenticator +
                            (enabled ? " with the internal scheme" : " with authentication_options.enabled false") +
                            ')');
                if (enabled && isTrue(get(dse, "authentication_options", "scheme_permissions")))
                    findings.add(blocking("SCHEME_PERMISSIONS",
                                          "authentication_options.scheme_permissions is true in dse.yaml"));
                String transitional = getString(dse, "authentication_options", "transitional_mode");
                if (enabled && transitional != null && !transitional.trim().equalsIgnoreCase("disabled"))
                    findings.add(warning("TRANSITIONAL_MODE", "authentication_options.transitional_mode is " +
                                                              transitional + " in dse.yaml"));
            }
            else
            {
                blocked.add("authenticator " + authenticator);
            }
        }
        else
        {
            checkLoadable("authenticator", authenticator);
        }

        if (isDseClass(roleManager))
        {
            if (roleManager.endsWith(".DseRoleManager"))
            {
                // the roles of a mode other than internal come from outside DSE: from LDAP or the tokens of OIDC
                List<String> external = new ArrayList<>();
                String mode = getString(dse, "role_management_options", "mode");
                if (mode != null && !mode.trim().equalsIgnoreCase(INTERNAL))
                    external.add("role_management_options.mode is " + mode + " in dse.yaml");
                Object byAuthentication = get(dse, "role_management_options", "mode_by_authentication");
                if (byAuthentication instanceof Map)
                {
                    for (Map.Entry<?, ?> entry : ((Map<?, ?>) byAuthentication).entrySet())
                    {
                        Object byScheme = entry.getValue();
                        if (byScheme != null && !byScheme.toString().trim().equalsIgnoreCase(INTERNAL))
                            external.add("role_management_options.mode_by_authentication." + entry.getKey() + " is " +
                                         byScheme + " in dse.yaml");
                    }
                }
                if (external.isEmpty())
                    changes.add("role_manager: CassandraRoleManager (was " + roleManager + " in mode internal)");
                else
                    blocked.addAll(external);
            }
            else
            {
                blocked.add("role_manager " + roleManager);
            }
        }
        else
        {
            checkLoadable("role manager", roleManager);
        }

        if (isDseClass(authorizer))
        {
            if (authorizer.endsWith(".DseAuthorizer"))
            {
                boolean enabled = isTrue(get(dse, "authorization_options", "enabled"));
                changes.add("authorizer: " + (enabled ? "CassandraAuthorizer" : "AllowAllAuthorizer") + " (was " +
                            authorizer + (enabled ? "" : " with authorization_options.enabled false") + ')');
            }
            else
            {
                blocked.add("authorizer " + authorizer);
            }
        }
        else
        {
            checkLoadable("authorizer", authorizer);
        }
        if (!blocked.isEmpty())
            findings.add(blocking("AUTH_SCHEME", "DSE authentication or role management HCD 2.0 does not have: " +
                                                 list(blocked)));
        else if (!changes.isEmpty())
            findings.add(warning("AUTH_CONFIG_CHANGE", "DSE security classes HCD 2.0 does not have: " + list(changes)));
    }

    /** Warns on a non-DSE security class, set in cassandra.yaml, that HCD 2.0 cannot load. */
    private void checkLoadable(String kind, @Nullable String className)
    {
        if (className != null && !loadable(className, "org.apache.cassandra.auth."))
            findings.add(warning("UNSUPPORTED_AUTH_CLASS", "the " + kind + ' ' + className + " is not in HCD 2.0"));
    }

    /** {@code endpoint_snitch}, or dse.yaml's {@code delegated_snitch} for {@code DseDelegateSnitch}; null if unset. */
    @Nullable
    private String dseSnitch()
    {
        String snitch = getString(layout.cassandraConf, "endpoint_snitch");
        // DSE 5.1 has no delegated_snitch
        if (!dse51 && snitch != null && snitch.endsWith(DSE_DELEGATE_SNITCH))
            return getString(layout.dseConf, "delegated_snitch"); // null when dse.yaml names none
        return snitch;
    }

    /** The snitch DSE runs with, or {@code GossipingPropertyFileSnitch} for DSE's own snitches and for none. */
    private String targetSnitch()
    {
        String snitch = dseSnitch();
        if (snitch == null || isDseClass(snitch) || snitch.endsWith(DSE_SIMPLE_SNITCH) ||
            snitch.endsWith(DSE_DELEGATE_SNITCH))
            return GOSSIPING_PROPERTY_FILE_SNITCH;
        return snitch;
    }

    private void checkSnitch(Map<String, Object> yaml, Map<String, Object> dse)
    {
        if (yaml.isEmpty())
            return;
        String configured = getString(yaml, "endpoint_snitch");
        String snitch = dseSnitch();
        String target = targetSnitch();
        String dcAndRack = local == null ? "the dc and rack of " + localSource
                                         : "dc=" + local.dataCenter + ", rack=" + local.rack;
        String runs = configured == null ? (dse51 ? "of DSE" : DSE_SIMPLE_SNITCH) + " (no endpoint_snitch)"
                    : !configured.endsWith(DSE_DELEGATE_SNITCH) ? configured
                    : configured + " delegating to " + (snitch == null ? "an unknown snitch" : snitch);
        if (target.equals(snitch) && !loadable(snitch, LOCATOR_PACKAGE))
            findings.add(warning("SNITCH", "the snitch " + runs + " is not in HCD 2.0"));
        else if (configured == null || configured.endsWith(DSE_DELEGATE_SNITCH) || !target.equals(snitch))
            findings.add(warning("SNITCH", "the snitch " + runs + " is not in HCD 2.0; target " + target + " with " +
                                           dcAndRack));
        if (snitch != null && snitch.endsWith(GOSSIPING_PROPERTY_FILE_SNITCH) && local != null)
        {
            String dc = layout.rackdcProperties.getProperty("dc");
            String rack = layout.rackdcProperties.getProperty("rack");
            if ((dc != null && !dc.trim().equals(local.dataCenter)) ||
                (rack != null && !rack.trim().equals(local.rack)))
                findings.add(warning("IDENTITY_MISMATCH", "cassandra-rackdc.properties says dc=" + dc + ", rack=" +
                                                          rack + " but " + localSource + " records " +
                                                          local.dataCenter + '/' + local.rack));
        }
        if (isEc2Snitch(snitch))
        {
            String suffix = layout.rackdcProperties.getProperty("dc_suffix");
            String shown = layout.unreadable.containsKey(NodeLayout.RACKDC) ? "unknown"
                         : suffix == null ? "none" : '\'' + suffix + '\'';
            findings.add(warning("EC2_NAMING", "the snitch " + snitch + " uses the legacy EC2 names (" + dcAndRack +
                                               ", dc_suffix " + shown + ')'));
        }
        String clusterName = getString(yaml, "cluster_name");
        if (local != null && clusterName != null && local.clusterName != null && !clusterName.equals(local.clusterName))
            findings.add(warning("IDENTITY_MISMATCH", "DSE's cassandra.yaml says cluster_name " + clusterName +
                                                      " but " + localSource + " records " + local.clusterName));
        Object numTokens = yaml.get("num_tokens");
        Integer tokens = local == null ? null : local.tokenCount();
        if (tokens != null && numTokens != null && !numTokens.toString().trim().equals(tokens.toString()))
            findings.add(warning("IDENTITY_MISMATCH", "DSE's cassandra.yaml says num_tokens " + numTokens +
                                                      " but " + localSource + " records " + tokens + " tokens"));
    }

    /**
     * DSE 5.1 publishes no native port of a node: drivers use one port for every node, so two ports block. DSE's main
     * port is {@code -Dcassandra.native_transport_port} of {@code jvm.options} when set, else cassandra.yaml's; with
     * client encryption enabled, DSE opens a second one when {@code native_transport_port_ssl} differs from it.
     * Without, DSE refuses to start when the yaml's two ports differ, and HCD 2.0 opens both, or refuses to start, when
     * the JVM option's port differs from {@code native_transport_port_ssl}.
     */
    private void checkNativePorts(Map<String, Object> yaml)
    {
        // an unreadable jvm.options is reported by its inspection
        String option = jvmProperties == null ? null : jvmProperties.get("cassandra.native_transport_port");
        String where = "-Dcassandra.native_transport_port" + (option == null || option.isEmpty() ? "" : "=" + option) +
                       " in " + layout.jvmOptions;
        Integer optionPort = option == null ? null : port(option);
        if (option != null && optionPort == null)
        {
            findings.add(blocking("NATIVE_PORTS", where + " is not a port number"));
            return;
        }
        Object port = yaml.get("native_transport_port");
        Object sslPort = yaml.get("native_transport_port_ssl");
        if (sslPort == null)
            return;
        boolean encrypted = isTrue(get(yaml, "client_encryption_options", "enabled"));
        // without client encryption DSE compares the yaml's values at start
        Integer yamlMain = port == null ? Integer.valueOf(9042) : yamlPort(port);
        Integer mainPort = encrypted && optionPort != null ? optionPort : yamlMain;
        if (mainPort == null)
        {
            findings.add(blocking("NATIVE_PORTS", notAPort("native_transport_port", port)));
            return;
        }
        Integer sslNumber = yamlPort(sslPort);
        if (sslNumber == null)
        {
            findings.add(blocking("NATIVE_PORTS", notAPort("native_transport_port_ssl", sslPort)));
            return;
        }
        if (mainPort.equals(sslNumber) && (optionPort == null || optionPort.equals(sslNumber)))
            return;
        String ssl = "native_transport_port_ssl " + sslNumber;
        if (!encrypted && !mainPort.equals(sslNumber))
            findings.add(blocking("NATIVE_PORTS", "DSE's cassandra.yaml sets " + ssl + ", different from " +
                                                  "native_transport_port " + mainPort + ", without client " +
                                                  "encryption, which DSE refuses at start"));
        else if (optionPort == null)
            findings.add(blocking("NATIVE_PORTS", "DSE's cassandra.yaml sets native_transport_port " + mainPort +
                                                  " and " + ssl));
        else
            findings.add(blocking("NATIVE_PORTS", where + " sets the native port, and DSE's cassandra.yaml sets " +
                                                  ssl));
    }

    /** The finding text of a port setting of cassandra.yaml {@link #yamlPort} does not read. */
    private static String notAPort(String setting, Object value)
    {
        String text = value.toString();
        if (value instanceof Number)
            return "DSE's cassandra.yaml sets " + setting + ' ' + text + ", which is not a port number";
        return "DSE's cassandra.yaml sets " + setting + ' ' + (text.isEmpty() ? "empty" : '\'' + text + '\'') +
               ", not a plain port number";
    }

    /** A TCP port number, null for any other value. */
    @Nullable
    private static Integer port(String value)
    {
        try
        {
            int port = Integer.parseInt(value.trim());
            return port >= 0 && port <= 65535 ? port : null;
        }
        catch (NumberFormatException e)
        {
            return null;
        }
    }

    /**
     * A port of cassandra.yaml: an integer number, or a string of plain decimal digits; a quoted value with a sign, a
     * leading zero, {@code 0x} or {@code _}, which DSE's loader converts, is null, as is any other value.
     */
    @Nullable
    private static Integer yamlPort(Object value)
    {
        if (value instanceof Integer)
            return port(value.toString());
        String text = value.toString().trim();
        return text.matches("0|[1-9][0-9]*") ? port(text) : null;
    }

    /** Reads {@code jvm.options} once, for the native port check and its own inspection. */
    private void readJvmOptions()
    {
        try
        {
            jvmProperties = layout.readJvmProperties();
        }
        catch (IOException | RuntimeException e)
        {
            jvmOptionsUnreadable = NodeLayout.reason(e);
        }
    }

    /** DSE 5.1's {@code jvm.options}: Thrift, the options HCD 2.0 refuses, a DSE Search data directory. */
    private void inspectJvmOptions()
    {
        Map<String, String> properties = jvmProperties;
        if (properties == null)
        {
            findings.add(blocking("UNREADABLE_INPUT", cannotRead(NodeLayout.JVM_OPTIONS) + layout.jvmOptions + " (" +
                                                      jvmOptionsUnreadable + ')'));
            return;
        }
        // the JVM option decides alone when it is set (Boolean.parseBoolean, as DSE reads it), else cassandra.yaml
        String startRpcOption = properties.get("cassandra.start_rpc");
        Object startRpc = layout.cassandraConf.get("start_rpc");
        if (startRpcOption != null ? Boolean.parseBoolean(startRpcOption)
                                   : !layout.unreadable.containsKey(NodeLayout.CASSANDRA_YAML) &&
                                     !NodeLayout.isFalse(startRpc))
            findings.add(blocking("THRIFT", "Thrift starts with DSE (" +
                                            (startRpcOption != null ? "-Dcassandra.start_rpc=" + startRpcOption +
                                                                      " in " + layout.jvmOptions
                                                                    : "start_rpc " + (startRpc == null ? "unset"
                                                                                                       : startRpc) +
                                                                      " in DSE's cassandra.yaml") + ')'));
        List<String> refused = new ArrayList<>();
        for (String property : REFUSED_JVM_PROPERTIES)
            if (Boolean.parseBoolean(properties.get(property)))
                refused.add("-D" + property + '=' + properties.get(property));
        if (!refused.isEmpty())
            findings.add(blocking("JVM_OPTIONS", layout.jvmOptions + " sets " + String.join(" and ", refused)));
        String solrDataDir = properties.get("dse.solr.data.dir");
        // the directory of dse.yaml has its own finding
        if (solrDataDir != null && !solrDataDir.equals(getString(layout.dseConf, "solr_data_dir")) &&
            exists(solrDataDir))
            findings.add(blocking("SOLR_DATA", "the DSE Search data directory " + solrDataDir +
                                               " (-Ddse.solr.data.dir in " + layout.jvmOptions + ") exists"));
    }

    /**
     * The key of the internode TLS settings DSE runs with: {@code encryption_options}, the old name DSE still reads,
     * when it is set, as DSE then takes it over {@code server_encryption_options}.
     */
    private static String serverEncryptionOptions(Map<String, Object> yaml)
    {
        return yaml.get("encryption_options") != null ? "encryption_options" : "server_encryption_options";
    }

    /** {@code internode_encryption} of the settings of {@link #serverEncryptionOptions}, {@code none} when unset. */
    private static String internodeEncryption(Map<String, Object> yaml)
    {
        String value = getString(yaml, serverEncryptionOptions(yaml), "internode_encryption");
        return value == null ? "none" : value.trim();
    }

    /** Blocks DSE 6.9.7+ without enable_legacy_ssl_storage_port true: peers dial a rolled-back node on that port. */
    private void checkInternodeTls(Map<String, Object> yaml)
    {
        String encryption = internodeEncryption(yaml);
        if (yaml.isEmpty() || encryption.equalsIgnoreCase("none"))
            return;
        Object options = yaml.get(serverEncryptionOptions(yaml));
        boolean keyPresent = options instanceof Map &&
                             ((Map<?, ?>) options).containsKey("enable_legacy_ssl_storage_port");
        Object legacy = options instanceof Map ? ((Map<?, ?>) options).get("enable_legacy_ssl_storage_port") : null;
        int[] minorAndPatch = DseCompat.dse6MinorAndPatch(localRelease);
        String release = minorAndPatch != null ? "DSE 6." + minorAndPatch[0] + '.' + minorAndPatch[1]
                       : local == null || local.releaseVersion == null ? "an unknown release"
                       : "release " + local.releaseVersion;
        String value = !keyPresent ? "absent" : legacy == null ? "set to no value" : shownYamlValue(legacy);
        String message = "internode_encryption: " + encryption + " on " + release +
                         ", enable_legacy_ssl_storage_port " + value;
        if (Boolean.TRUE.equals(requiresLegacySslStoragePort(minorAndPatch)) && !isDseTrue(legacy))
            findings.add(blocking("INTERNODE_TLS", message + "; DSE 6.9.7 and later need it true"));
        else
            findings.add(warning("INTERNODE_TLS", message));
    }

    /** A YAML value as written: a string in double quotes, spaces kept, as DSE reads it differently. */
    private static String shownYamlValue(Object value)
    {
        return value instanceof String ? '"' + (String) value + '"' : String.valueOf(value);
    }

    /** YAML 1.1 true/yes/on in any case, untrimmed, as DSE reads a boolean even when quoted. */
    @VisibleForTesting
    static boolean isDseTrue(@Nullable Object value)
    {
        if (value == null)
            return false;
        // no trim: ConstructYamlBool looks the value up as written, so a quoted value with spaces is no boolean for DSE
        String text = value.toString().toLowerCase(Locale.ROOT);
        return text.equals("true") || text.equals("yes") || text.equals("on");
    }

    /**
     * Whether internode TLS needs DSE's {@code enable_legacy_ssl_storage_port: true}: true from DSE 6.9.7, false for
     * DSE 6.8 and 6.9.0 to 6.9.6 (always TLS on {@code ssl_storage_port}), null for other or unreadable releases.
     */
    @VisibleForTesting
    @Nullable
    static Boolean requiresLegacySslStoragePort(@Nullable int[] minorAndPatch)
    {
        if (minorAndPatch == null || (minorAndPatch[0] != 8 && minorAndPatch[0] != 9))
            return null;
        return minorAndPatch[0] == 9 && minorAndPatch[1] >= 7;
    }

    /**
     * Whether a YAML value is set to something: neither absent, nor written with no value, nor an empty list, map or
     * string.
     */
    @VisibleForTesting
    static boolean isSetValue(@Nullable Object value)
    {
        if (value == null)
            return false;
        if (value instanceof Collection)
            return !((Collection<?>) value).isEmpty();
        if (value instanceof Map)
            return !((Map<?, ?>) value).isEmpty();
        return !value.toString().trim().isEmpty();
    }

    /** The {@code class_name} of a {@code hints_compression} setting, or the value as written when it has none. */
    private static String compressorOf(Object hintsCompression)
    {
        if (hintsCompression instanceof List && !((List<?>) hintsCompression).isEmpty() &&
            ((List<?>) hintsCompression).get(0) instanceof Map)
        {
            Object className = ((Map<?, ?>) ((List<?>) hintsCompression).get(0)).get("class_name");
            if (className != null)
                return "class_name " + className;
        }
        return String.valueOf(hintsCompression);
    }

    private static boolean isDseClass(@Nullable String className)
    {
        return className != null && className.startsWith(DSE_CLASS_PREFIX);
    }

    /**
     * Whether a snitch class is one of the {@link #EC2_SNITCHES}, named by its simple name or in full in
     * {@code org.apache.cassandra.locator}. A class of that name in another package (DSE's own, or a third party's) is
     * not taken for it: the tool cannot tell whether it derives its names as {@code Ec2Snitch} does.
     */
    @VisibleForTesting
    static boolean isEc2Snitch(@Nullable String className)
    {
        if (className == null)
            return false;
        String trimmed = className.trim();
        String simpleName = trimmed.startsWith(LOCATOR_PACKAGE) ? trimmed.substring(LOCATOR_PACKAGE.length()) : trimmed;
        return EC2_SNITCHES.contains(simpleName);
    }

    /**
     * Whether a class named in a configuration, possibly by its simple name in {@code defaultPackage}, is in this
     * software; the class is not initialised.
     */
    private static boolean loadable(String className, String defaultPackage)
    {
        try
        {
            FBUtilities.classForName(className.contains(".") ? className : defaultPackage + className, Object.class,
                                     "class");
            return true;
        }
        catch (RuntimeException e)
        {
            return false;
        }
    }

    // ---- data directories ----

    private void inspectDataDirectories()
    {
        liveBytesByDataDirectory.putAll(scanDataDirectories(layout.dataDirectories, dse51, true, findings,
                                                            tableListings));
        report.inputs.put("live_sstable_bytes", new LinkedHashMap<>(liveBytesByDataDirectory));
        checkDiskSpace();
    }

    /**
     * Checks the names of the sstables of the data directories, and with {@code solr} that no DSE Search data is left;
     * returns their size in bytes by data directory. The listings of the table directories are added to
     * {@code tableListings} when not null.
     */
    static Map<String, Long> scanDataDirectories(List<File> dataDirectories, boolean dse51, boolean solr,
                                                 List<Finding> findings,
                                                 @Nullable List<TableListing> tableListings)
    {
        Map<String, Long> liveBytesByDataDirectory = new LinkedHashMap<>();
        List<String> unreadableTransactionLogs = new ArrayList<>();
        List<String> invalidTransactionLogs = new ArrayList<>();
        Map<String, Map<String, List<String>>> formatProblemsFound = new TreeMap<>();
        for (File dataDirectory : dataDirectories)
        {
            if (!dataDirectory.isDirectory())
            {
                findings.add(blocking("UNREADABLE_INPUT", "the data directory " + dataDirectory +
                                                          " does not exist or is not a directory"));
                continue;
            }
            File solrData = new File(dataDirectory, DseNonCoreTraces.SOLR_DATA);
            if (solr && solrData.exists())
                findings.add(blocking("SOLR_DATA", "the DSE Search data directory " + solrData + " exists"));
            long bytes = 0;
            try
            {
                for (File keyspace : dataDirectory.listUnchecked(File::isDirectory))
                {
                    // every directory of a keyspace directory is a table directory, named <table>-<id>, or <table>
                    // for a table created before Cassandra 2.1; snapshots and backups live inside table directories
                    if (keyspace.name().equals(DseNonCoreTraces.SOLR_DATA))
                        continue; // reported above, and its index files are no sstables
                    for (File table : keyspace.listUnchecked(File::isDirectory))
                    {
                        try
                        {
                            bytes += inspectTableDirectory(keyspace.name() + '.' + tableName(table.name()), table,
                                                           dse51, formatProblemsFound, unreadableTransactionLogs,
                                                           invalidTransactionLogs, tableListings);
                        }
                        catch (RuntimeException e)
                        {
                            // a table DSE drops during the scan takes its directory away: nothing left to check
                            if (table.exists())
                                findings.add(blocking("UNREADABLE_INPUT", "cannot list the table directory " + table +
                                                                          ": " + rootCause(e)));
                        }
                    }
                }
            }
            catch (RuntimeException e)
            {
                findings.add(blocking("UNREADABLE_INPUT", "cannot list the data directory " + dataDirectory + ": " +
                                                          e.getMessage()));
            }
            liveBytesByDataDirectory.put(dataDirectory.toString(), bytes);
        }
        for (Map.Entry<String, Map<String, List<String>>> problem : formatProblemsFound.entrySet())
        {
            List<String> items = new ArrayList<>();
            for (Map.Entry<String, List<String>> table : problem.getValue().entrySet())
                items.add(table.getKey() + ": " + table.getValue().size() + " (" + Collections.min(table.getValue()) +
                          (table.getValue().size() > 1 ? ", ..." : "") + ')');
            String message = problem.getKey() + ": " + list(items);
            if (problem.getKey().equals(OLDER_TRIE))
                findings.add(info("OLDER_TRIE", message));
            else
                findings.add(blocking(problem.getKey().equals(WITHOUT_TOC) ? "SSTABLE_WITHOUT_TOC" : "SSTABLE_FORMAT",
                                      message));
        }
        if (!unreadableTransactionLogs.isEmpty())
            findings.add(warning("TXN_LOG_UNREADABLE", "transaction logs that cannot be read, " + LISTED_WITHOUT_LOGS +
                                                       list(unreadableTransactionLogs)));
        if (!invalidTransactionLogs.isEmpty())
            findings.add(blocking("TXN_LOG_INVALID", "transaction logs whose records fail verification, " +
                                                     LISTED_WITHOUT_LOGS + list(invalidTransactionLogs)));
        return liveBytesByDataDirectory;
    }

    /**
     * The table of a table directory: {@code <table>} of {@code <table>-<id>}, or the name of a directory without an
     * id.
     */
    private static String tableName(String directoryName)
    {
        int dash = directoryName.lastIndexOf('-');
        String table = dash > 0 ? directoryName.substring(0, dash) : null;
        return table != null && DseTableReader.isDirectoryOf(directoryName, table) ? table : directoryName;
    }

    /**
     * Checks the sstables of a table directory (and of its secondary index directories); returns their size in bytes.
     * The listing of each directory is added to {@code tableListings} when not null.
     */
    private static long inspectTableDirectory(String table, File directory, boolean dse51,
                                              Map<String, Map<String, List<String>>> problems,
                                              List<String> unreadableTransactionLogs,
                                              List<String> invalidTransactionLogs,
                                              @Nullable List<TableListing> tableListings)
    {
        long bytes = 0;
        for (File file : directory.listUnchecked(f -> true))
        {
            if (file.isDirectory())
            {
                // .<index name> holds the sstables of a legacy secondary index; snapshots and backups are not live
                if (file.name().startsWith("."))
                    bytes += inspectTableDirectory(table + " (index " + file.name().substring(1) + ')', file, dse51,
                                                   problems, unreadableTransactionLogs, invalidTransactionLogs,
                                                   tableListings);
                continue;
            }
            bytes += file.length();
        }
        // committed sstables only, so a flush or compaction in progress is no finding; a transaction log that cannot be
        // read or fails verification falls back to every Data.db file, which may include replaced sstables and ones
        // still being written: those without a TOC.txt are named in the log's entry (TXN_LOG_UNREADABLE,
        // TXN_LOG_INVALID), not SSTABLE_WITHOUT_TOC. Each copy of a log is verified alone: copies on several data
        // directories that each verify but disagree are no finding here, and fail the start.
        List<File> committed;
        boolean throughLogs = true;
        try
        {
            committed = DseTableReader.committedFiles(directory, DseTableReader::isFinalDataFile);
        }
        catch (RuntimeException e)
        {
            committed = List.of(directory.listUnchecked(f -> f.isFile() && f.name().endsWith("-Data.db")));
            throughLogs = false;
            // the tool does not log what verification found, so the entry names the log and its records' errors
            String invalidLog = LifecycleTransaction.invalidTransactionLog(e);
            if (invalidLog != null)
                invalidTransactionLogs.add(logEntry(directory, invalidLog, committed));
            else
                unreadableTransactionLogs.add(logEntry(directory, rootCause(e), committed));
        }
        for (File file : committed)
        {
            String name = file.name();
            String problem = sstableProblem(name, dse51);
            if (problem != null)
                problems.computeIfAbsent(problem, p -> new TreeMap<>())
                        .computeIfAbsent(table, t -> new ArrayList<>())
                        .add(name);
            if (throughLogs && !hasToc(file))
                problems.computeIfAbsent(WITHOUT_TOC, p -> new TreeMap<>())
                        .computeIfAbsent(table, t -> new ArrayList<>())
                        .add(name);
        }
        if (tableListings != null)
            tableListings.add(new TableListing(table, directory, committed, throughLogs));
        return bytes;
    }

    /** The entry of a transaction log that cannot be used: the directory, why, and its sstables without a TOC.txt. */
    private static String logEntry(File directory, String problem, List<File> dataFiles)
    {
        List<String> withoutToc = new ArrayList<>();
        for (File file : dataFiles)
            if (!hasToc(file))
                withoutToc.add(file.name());
        Collections.sort(withoutToc);
        return directory + " (" + problem + (withoutToc.isEmpty() ? "" : "; without a TOC.txt: " + list(withoutToc)) +
               ')';
    }

    /** Whether the sstable of a {@code -Data.db} file has its {@code TOC.txt}, which is written last. */
    private static boolean hasToc(File dataFile)
    {
        String name = dataFile.name();
        return new File(dataFile.parent(), name.substring(0, name.length() - "Data.db".length()) + "TOC.txt").exists();
    }

    /** What the findings of a transaction log that cannot be used say about the sstables of its directory. */
    static final String LISTED_WITHOUT_LOGS = "the sstables of their directory checked for their format only, " +
                                              "those without a TOC.txt named in each entry: ";
    static final String BIG_FORMAT = "big sstables, which DSE 6 does not write";
    static final String OLDER_BIG = "big sstables older than me";
    static final String TRIE_FORMAT = "trie sstables, which DSE 5.1 does not write";
    /** The version in an sstable name of Cassandra 2.1 and older, such as {@code ka} in {@code ks-t-ka-1-Data.db}. */
    private static final Pattern LEGACY_VERSION = Pattern.compile("[a-z]{2}");
    static final String NEWER_BIG = "big sstables newer than me";
    static final String NEWER_TRIE = "trie sstables newer than bb";
    static final String OLDER_TRIE = "trie sstables older than bb";
    static final String WITHOUT_TOC = "sstables without a TOC.txt";
    /** The newest big version DSE 6 reads (the startup checks of {@code DSE_6} use the same). */
    static final String DSE_6_MAX_BIG_VERSION = "me";
    static final String NON_NUMERIC_ID = "sstables with a non-numeric id";
    static final String UNKNOWN_NAME = "sstable files of an unknown format or name";

    /**
     * What is wrong with a {@code -Data.db} file name of a DSE node's data directory, or null when it is a {@code bb}
     * sstable (DSE 5.1: a big {@code me} one); {@link #OLDER_TRIE} is a note, not a problem.
     */
    @Nullable
    static String sstableProblem(String fileName, boolean dse51)
    {
        List<String> tokens = Splitter.on('-').splitToList(fileName);
        // <keyspace>-<table>-<version>-<generation>-Data.db: a name before Cassandra 2.2, which DSE 5.1 still reads
        if (dse51 && tokens.size() == 5 && LEGACY_VERSION.matcher(tokens.get(2)).matches() &&
            tokens.get(2).compareTo("ma") < 0)
            return OLDER_BIG;
        if (tokens.size() != 4)
            return UNKNOWN_NAME;
        SSTableFormat<?, ?> format = DatabaseDescriptor.getSSTableFormats().get(tokens.get(2));
        if (format == null || !Version.validate(tokens.get(0)))
            return UNKNOWN_NAME;
        if (format instanceof BigFormat && !dse51)
            return tokens.get(0).compareTo(DSE_6_MAX_BIG_VERSION) > 0 ? NEWER_BIG : BIG_FORMAT;
        if (format instanceof BigFormat)
        {
            int order = tokens.get(0).compareTo(DseCompatibilityConfig.DSE_51_BIG_VERSION);
            if (order != 0)
                return order < 0 ? OLDER_BIG : NEWER_BIG;
        }
        else if (!(format instanceof BtiFormat))
        {
            return UNKNOWN_NAME;
        }
        else if (dse51)
        {
            return TRIE_FORMAT;
        }
        SSTableId id;
        try
        {
            id = SSTableIdFactory.instance.fromString(tokens.get(1));
        }
        catch (RuntimeException e)
        {
            return UNKNOWN_NAME;
        }
        if (!(id instanceof SequenceBasedSSTableId))
            return NON_NUMERIC_ID;
        if (dse51)
            return null;
        if (tokens.get(0).compareTo(DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION) > 0)
            return NEWER_TRIE;
        if (tokens.get(0).compareTo(DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION) < 0)
            return OLDER_TRIE;
        return null;
    }

    private void checkDiskSpace()
    {
        Map<FileStore, Long> liveBytes = new LinkedHashMap<>();
        Map<FileStore, List<String>> directories = new LinkedHashMap<>();
        for (File dataDirectory : layout.dataDirectories)
        {
            Long bytes = liveBytesByDataDirectory.get(dataDirectory.toString());
            if (bytes == null || !dataDirectory.isDirectory())
                continue;
            try
            {
                FileStore store = Files.getFileStore(dataDirectory.toPath());
                liveBytes.merge(store, bytes, Long::sum);
                directories.computeIfAbsent(store, s -> new ArrayList<>()).add(dataDirectory.toString());
            }
            catch (IOException e)
            {
                findings.add(warning("LOW_DISK_SPACE", "cannot read the free space of " + dataDirectory + ": " +
                                                       e.getMessage()));
            }
        }
        Map<String, String> space = new LinkedHashMap<>();
        for (Map.Entry<FileStore, Long> entry : liveBytes.entrySet())
        {
            try
            {
                long usable = entry.getKey().getUsableSpace();
                space.put(String.join(",", directories.get(entry.getKey())),
                          "sstables " + entry.getValue() + " bytes, usable " + usable + " bytes");
                if (usable < entry.getValue())
                    findings.add(warning("LOW_DISK_SPACE", "the file system of " + directories.get(entry.getKey()) +
                                                           " has " + usable + " bytes free for " + entry.getValue() +
                                                           " bytes of sstables"));
            }
            catch (IOException e)
            {
                findings.add(warning("LOW_DISK_SPACE", "cannot read the free space of " +
                                                       directories.get(entry.getKey()) + ": " + e.getMessage()));
            }
        }
        report.inputs.put("disk_space", space);
    }

    /** Whether a compressor class is one of DSE's encrypting ones, which HCD 2.0 lacks: its name holds "encrypt". */
    static boolean isEncryptingCompressor(String className)
    {
        return className.toLowerCase(Locale.ROOT).contains("encrypt");
    }

    /**
     * The sstables whose {@code CompressionInfo.db} still names an encrypting compressor, or cannot be read (missing
     * while their {@code TOC.txt} lists it included): HCD 2.0 has no encrypting compressor and fails to open such an
     * sstable. Those of a table the schema no longer encrypts until they are rewritten after the schema change of
     * {@code TDE_TABLE}, if the rewrite was skipped or failed on this node; those of
     * {@link #SYSTEM_INFO_ENCRYPTED_TABLES} while {@code system_info_encryption} is off in dse.yaml (it has its own
     * finding while on). The tables the schema still encrypts have their finding from the schema check. The sstables
     * are those the data directory scan listed: of committed transactions, as DSE deletes those a committed rewrite
     * replaced in the background, or every one when the transaction logs cannot be used.
     */
    private void inspectEncryptedSSTables()
    {
        boolean systemInfoEncryption = isTrue(get(layout.dseConf, "system_info_encryption", "enabled"));
        List<String> systemInfoEncrypted = new ArrayList<>();
        List<String> encrypted = new ArrayList<>();
        for (TableListing listing : tableListings)
        {
            boolean systemInfo = SYSTEM_INFO_ENCRYPTED_TABLES.contains(listing.table);
            if (systemInfo && systemInfoEncryption || schemaEncryptedTables.contains(listing.table))
                continue;
            List<String> found = systemInfo ? systemInfoEncrypted : encrypted;
            String withoutLogs = listing.throughLogs ? "" : ", listed without the transaction logs";
            for (File data : listing.dataFiles)
            {
                String name = data.name().substring(0, data.name().length() - "Data.db".length()) +
                              "CompressionInfo.db";
                File compressionInfo = new File(listing.directory, name);
                try
                {
                    String compressor = sstableCompressor(compressionInfo.toPath());
                    if (isEncryptingCompressor(compressor))
                        found.add(listing.table + ": " + compressionInfo + " (" + compressor + withoutLogs + ')');
                }
                catch (NoSuchFileException e)
                {
                    // an uncompressed sstable, or one a compaction removed since the listing (with its TOC.txt)
                    if (tocLists(data, "CompressionInfo.db"))
                        found.add(listing.table + ": " + compressionInfo + " (cannot be read: missing, listed in " +
                                  "its TOC.txt" + withoutLogs + ')');
                }
                catch (IOException e)
                {
                    // listed without the logs, an sstable without a TOC.txt may still be being written: the entry of
                    // its transaction log names it
                    if (listing.throughLogs || hasToc(data))
                        found.add(listing.table + ": " + compressionInfo + " (cannot be read: " + rootCause(e) +
                                  withoutLogs + ')');
                }
            }
        }
        if (!systemInfoEncrypted.isEmpty())
            findings.add(blocking("TDE_TABLE", "sstables of the tables system_info_encryption encrypts, still " +
                                               "encrypted or with a CompressionInfo.db that cannot be read, while " +
                                               (layout.unreadable.containsKey(NodeLayout.DSE_YAML)
                                                ? "dse.yaml cannot be read: "
                                                : "the setting is off in dse.yaml: ") +
                                               list(systemInfoEncrypted)));
        if (!encrypted.isEmpty())
            findings.add(blocking("TDE_TABLE", "sstables still encrypted, or with a CompressionInfo.db that cannot be " +
                                               "read: " + list(encrypted)));
    }

    /**
     * DSE 5.1: the sstables whose serialization header names a column the table no longer has (of that kind, static or
     * regular), of a type the DSE 5.1 mode does not write once its user types are expanded, as HCD 2.0 reads a dropped
     * column: a non-frozen UDT, which becomes a non-frozen tuple, or a custom type. Every compaction, scrub, cleanup
     * and {@code upgradesstables -a} of such an sstable fails; DSE 5.1 rewrites an sstable with the table's columns
     * only. The header's type decides, not the dropped column's record, which a column dropped again under another
     * type replaces, and which older releases wrote as a frozen tuple.
     */
    private void inspectSSTablesNamingDroppedColumns()
    {
        List<String> naming = new ArrayList<>();
        for (TableListing listing : tableListings)
        {
            Set<String> live = columnsOfTablesWithDroppedColumns.get(listing.table);
            if (live == null)
                continue;
            for (File data : listing.dataFiles)
            {
                try
                {
                    Descriptor descriptor = Descriptor.fromFileWithComponent(data, false).left;
                    SerializationHeader.Component header =
                        StatsComponent.load(descriptor, MetadataType.HEADER).serializationHeader();
                    if (header == null)
                    {
                        if (data.exists() && (listing.throughLogs || hasToc(data)))
                            naming.add(listing.table + ": " + data + " (no serialization header)");
                        continue;
                    }
                    Set<String> named = new TreeSet<>();
                    for (boolean isStatic : new boolean[]{ true, false })
                    {
                        Map<ByteBuffer, AbstractType<?>> columns = isStatic ? header.getStaticColumns()
                                                                            : header.getRegularColumns();
                        for (Map.Entry<ByteBuffer, AbstractType<?>> column : columns.entrySet())
                        {
                            String name = UTF8Type.instance.getString(column.getKey());
                            AbstractType<?> type =
                                Dse51ColumnTypes.withFrozenTuples(column.getValue()).expandUserTypes();
                            if (!live.contains((isStatic ? "static " : "regular ") + name)
                                && Dse51ColumnTypes.unreadable(type) != null)
                                named.add(SchemaInspector.safe(name));
                        }
                    }
                    if (!named.isEmpty() && data.exists())
                        naming.add(listing.table + ": " + data + " (" + String.join(", ", named) + ')');
                }
                catch (IOException | RuntimeException | FSError e)
                {
                    // an sstable a compaction removed since the listing is no finding
                    if (data.exists() && (listing.throughLogs || hasToc(data)))
                        naming.add(listing.table + ": " + data + " (its serialization header cannot be read: " +
                                   rootCause(e) + ')');
                }
            }
        }
        if (!naming.isEmpty())
            findings.add(blocking("DROPPED_COLUMN_TYPE",
                                  "sstables whose serialization header names a dropped column of a type the DSE 5.1 " +
                                  "mode does not write, a non-frozen UDT or a custom type, which HCD 2.0 cannot " +
                                  "compact in that mode: " + list(naming)));
    }

    /**
     * The simple class name of the compressor a {@code CompressionInfo.db} file names first; nothing else of the file
     * is read.
     */
    private static String sstableCompressor(Path file) throws IOException
    {
        try (DataInputStream in = new DataInputStream(Files.newInputStream(file)))
        {
            String name = in.readUTF();
            return name.substring(name.lastIndexOf('.') + 1);
        }
    }

    /** Whether the {@code TOC.txt} of the sstable of a {@code -Data.db} file lists the component; false without it. */
    private static boolean tocLists(File dataFile, String component)
    {
        String name = dataFile.name();
        File toc = new File(dataFile.parent(), name.substring(0, name.length() - "Data.db".length()) + "TOC.txt");
        try
        {
            for (String line : Files.readAllLines(toc.toPath(), StandardCharsets.UTF_8))
            {
                if (line.trim().equals(component))
                    return true;
            }
            return false;
        }
        catch (IOException e)
        {
            return false;
        }
    }

    // ---- hints, commit log, metadata ----

    private void inspectHints()
    {
        File directory = layout.hintsDirectory;
        // a path whose attributes cannot be read is not absent: the listing below reports it
        if (Files.notExists(directory.toPath()))
        {
            findings.add(info("HINTS", "no hints directory at " + directory));
            return;
        }
        Map<String, String> targets = new LinkedHashMap<>();
        for (NodesEntry peer : peers)
        {
            InetAddress address = peer.address();
            if (peer.hostId != null)
                targets.put(peer.hostId.toString(), (address == null ? "(no address)" : address.getHostAddress()) +
                                                    (isUpgraded(peer) ? ", upgraded to HCD 2.0" : ", DSE"));
        }
        if (local != null && local.hostId != null)
            targets.put(local.hostId.toString(), "this node");
        Map<String, Integer> pendingHintsByTarget = new TreeMap<>();
        Map<String, Integer> notInRing = new TreeMap<>();
        List<String> notDse = new ArrayList<>();
        List<String> compressed = new ArrayList<>();
        List<String> unreadableHeaders = new ArrayList<>();
        List<String> failingHeaders = new ArrayList<>();
        List<String> damaged = new ArrayList<>();
        List<String> unverified = new ArrayList<>();
        List<String> truncated = new ArrayList<>();
        try
        {
            for (File file : directory.listUnchecked(File::isFile))
            {
                Matcher matcher = HINTS_FILE.matcher(file.name());
                if (!matcher.matches())
                    continue;
                String hostId = matcher.group(1);
                // DSE 6 names its files v<version>, DSE 5.1 and HCD 2.0 in the DSE modes with their version 1 alone
                boolean dseFile = dse51 ? matcher.group(3).isEmpty() && DSE51_HINTS_VERSION.equals(matcher.group(4))
                                        : !matcher.group(3).isEmpty();
                boolean dse6ModeFile = !dse51 && !dseFile && DSE_MODE_HINTS_VERSION.equals(matcher.group(4));
                if (!dseFile && !dse6ModeFile)
                {
                    notDse.add(file.name());
                    continue;
                }
                // a file of HCD 2.0 in the mode has a compression DSE 6 builds (its start refuses any other), but a
                // crash may have cut it: it is read to its end
                if (dse6ModeFile)
                    checkHintsFile(file, damaged, unverified, truncated);
                if (dseFile)
                {
                    try
                    {
                        // the names of the parameters only: the values of an encryption may hold key material
                        HintsFileHeader header = hintsFileHeader(file.toPath());
                        if (header != null && !header.parameters.isEmpty())
                            compressed.add(file.name() + " (" +
                                           String.join(", ", new TreeSet<>(header.parameters.keySet())) + ')');
                    }
                    catch (IOException | RuntimeException e)
                    {
                        // HCD 2.0 skips a DSE 6 file whose descriptor it cannot read, and fails at its start on a
                        // file of DSE 5.1 whose descriptor fails a checksum, as DSE 5.1 does
                        if (dse51 && e instanceof DamagedHeader && ((DamagedHeader) e).checksumMismatch)
                            failingHeaders.add(file.name() + " (" + e.getMessage() + ')');
                        else
                            unreadableHeaders.add(file.name() + " (" + rootCause(e) + ')');
                    }
                }
                String target = targets.get(hostId);
                if (target == null)
                    notInRing.merge(hostId, 1, Integer::sum);
                else
                    pendingHintsByTarget.merge(hostId + " (" + target + ')', 1, Integer::sum);
            }
        }
        catch (RuntimeException e)
        {
            findings.add(warning("PENDING_HINTS", "cannot list the hints directory " + directory + ": " +
                                                  e.getMessage()));
            return;
        }
        if (!pendingHintsByTarget.isEmpty())
        {
            List<String> items = new ArrayList<>();
            pendingHintsByTarget.forEach((target, files) -> items.add(target + ": " + files + " file(s)"));
            findings.add(warning("PENDING_HINTS", "DSE hints files not delivered yet: " + list(items)));
        }
        if (!notInRing.isEmpty())
        {
            List<String> items = new ArrayList<>();
            notInRing.forEach((hostId, files) -> items.add(hostId + ": " + files + " file(s)"));
            // without the local and peers entries a host id may be of a peer or of this node: an info, not a warning
            if (local != null && peersRead)
                findings.add(warning("PENDING_HINTS",
                                     "DSE hints files for host ids neither in " + localSource + " nor in " +
                                     peersSource + ": " +
                                     list(items) +
                                     (peersFileMissing ? "; nodes/peers is missing (NO_PEERS_FILE)" : "")));
            else
                findings.add(info("PENDING_HINTS",
                                  "DSE hints files for host ids not checked, " + localSource + " or " + peersSource +
                                  " not read: " +
                                  list(items)));
        }
        if (!compressed.isEmpty())
            findings.add(blocking("HINTS_COMPRESSION", "DSE hints files compressed or encrypted: " + list(compressed)));
        if (!unreadableHeaders.isEmpty())
            findings.add(warning("HINTS_UNREADABLE", "DSE hints files whose header cannot be read: " +
                                                     list(unreadableHeaders)));
        if (!failingHeaders.isEmpty())
            findings.add(blocking("HINTS_UNREADABLE", "DSE hints files whose descriptor fails its checksum, on which " +
                                                      "HCD 2.0 fails at its start: " + list(failingHeaders)));
        if (!damaged.isEmpty())
            findings.add(warning("HINTS_DAMAGED", "hints files of HCD 2.0 that cannot be read to their end, which " +
                                                  "DSE does not deliver whole: " + list(damaged)));
        // not known to be damaged: blocking, so that they are not moved out of the hints directory as damaged ones
        if (!unverified.isEmpty())
            findings.add(blocking("HINTS_UNVERIFIED", "hints files of HCD 2.0 this check cannot read to their end: " +
                                                      list(unverified)));
        if (!truncated.isEmpty())
            findings.add(warning("HINTS_TRUNCATED", "hints files of HCD 2.0 of which DSE drops some hints: " +
                                                    list(truncated)));
        // DSE 5.1 never delivers another version and blocks the later files of the target; DSE 6 delivers its own
        // and those of version 1 HCD 2.0 writes in the DSE 6 modes, never another version
        String notDseFiles = "hints files DSE did not write: " + list(notDse);
        if (!notDse.isEmpty())
            findings.add(dse51 ? blocking("NON_DSE_HINTS", notDseFiles) : warning("NON_DSE_HINTS", notDseFiles));
    }

    /**
     * Reads a version-1 hints file of HCD 2.0 to its end, its descriptor first (both checksums, the length of its
     * parameters bounded, version 1: DSE 6 fails on a descriptor it cannot read when it loads its hints); adds it to
     * {@code damaged}, {@code unverified} (a file this check cannot read here) or {@code truncated}.
     */
    private static void checkHintsFile(File file, List<String> damaged, List<String> unverified,
                                       List<String> truncated)
    {
        try
        {
            HintsFileHeader header = hintsFileHeader(file.toPath());
            if (header == null)
            {
                damaged.add(file.name() + " (empty)");
                return;
            }
            if (!DSE_MODE_HINTS_VERSION.equals(Integer.toString(header.version)))
            {
                damaged.add(file.name() + " (version " + header.version + " by its descriptor)");
                return;
            }
        }
        catch (DamagedHeader | EOFException e)
        {
            damaged.add(file.name() + " (" + rootCause(e) + ')');
            return;
        }
        catch (IOException | RuntimeException e)
        {
            // a file that cannot be opened or read here is not known to be damaged
            unverified.add(file.name() + " (" + rootCause(e) + ')');
            return;
        }
        Dse51HintsFileCheck.Outcome outcome;
        try
        {
            outcome = Dse51HintsFileCheck.checkForDse6(file.toPath());
        }
        catch (IOException | RuntimeException | LinkageError e)
        {
            unverified.add(file.name() + " (" + rootCause(e) + ')');
            return;
        }
        if (outcome.damaged != null)
            damaged.add(file.name() + " (" + outcome.damaged + ')');
        else if (outcome.unverified != null)
            unverified.add(file.name() + " (" + outcome.unverified + ')');
        else if (outcome.truncated != null)
            truncated.add(file.name() + " (" + outcome.truncated + ')');
    }

    /** The descriptor of a hints file: its version, its target and its parameters (compression or encryption). */
    static final class HintsFileHeader
    {
        final int version;
        final UUID hostId;
        final Map<String, Object> parameters;

        HintsFileHeader(int version, UUID hostId, Map<String, Object> parameters)
        {
            this.version = version;
            this.hostId = hostId;
            this.parameters = parameters;
        }
    }

    /** A descriptor whose content is damaged, as opposed to a file that cannot be opened or read. */
    static final class DamagedHeader extends IOException
    {
        /** whether a checksum of the descriptor does not match: HintsDescriptor then fails with FSReadError */
        final boolean checksumMismatch;

        DamagedHeader(String message)
        {
            this(message, false);
        }

        DamagedHeader(String message, boolean checksumMismatch)
        {
            super(message);
            this.checksumMismatch = checksumMismatch;
        }
    }

    /**
     * The descriptor of a DSE hints file, read as {@code HintsDescriptor} lays it out, whose reader is not public; null
     * for an empty file.
     * @throws DamagedHeader when the descriptor fails a checksum, gives an impossible parameters length or holds no
     * valid JSON; {@link EOFException} when it is cut short; another {@code IOException} when the file cannot be read
     */
    @Nullable
    static HintsFileHeader hintsFileHeader(Path file) throws IOException
    {
        if (Files.size(file) == 0)
            return null;
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(
             Files.newInputStream(file, StandardOpenOption.READ))))
        {
            CRC32 crc = new CRC32();
            int version = in.readInt();
            FBUtilities.updateChecksumInt(crc, version);
            long[] values = new long[3];
            for (int i = 0; i < 3; i++)
            {
                // the timestamp and the two halves of the host id, each checksummed low half first
                values[i] = in.readLong();
                FBUtilities.updateChecksumInt(crc, (int) (values[i] & 0xFFFFFFFFL));
                FBUtilities.updateChecksumInt(crc, (int) (values[i] >>> 32));
            }
            int length = in.readInt();
            FBUtilities.updateChecksumInt(crc, length);
            if (in.readInt() != (int) crc.getValue())
                throw new DamagedHeader("the checksum of its header does not match", true);
            if (length < 0 || length > MAX_HINTS_PARAMETERS_BYTES)
                throw new DamagedHeader("its header gives parameters of " + length + " bytes");
            byte[] parameters = new byte[length];
            in.readFully(parameters);
            crc.update(parameters, 0, length);
            if (in.readInt() != (int) crc.getValue())
                throw new DamagedHeader("the checksum of its parameters does not match", true);
            try
            {
                return new HintsFileHeader(version, new UUID(values[1], values[2]),
                                           JsonUtils.fromJsonMap(parameters));
            }
            catch (RuntimeException e)
            {
                // not the parser's message, which can quote the parameters
                throw new DamagedHeader("its parameters are not valid JSON");
            }
        }
    }

    private static boolean isUpgraded(NodesEntry peer)
    {
        CassandraVersion release = parse(peer.releaseVersion);
        return release != null && isUpgradedRelease(release);
    }

    /**
     * Whether a release recorded for a peer has the major version of this build ({@link #upgradedMajor}): a node
     * already upgraded. Any other release that is not a DSE 6 one (DSE 5.1's {@code 3.11.x}, HCD 1.2's
     * {@code 4.0.11.x}, ...) is a node that cannot be in the cluster at the upgrade.
     */
    static boolean isUpgradedRelease(CassandraVersion release)
    {
        return release.major == upgradedMajor();
    }

    /**
     * The major version of the release of this build, or {@link #HCD_20_MAJOR} when the build does not know its
     * release.
     */
    static int upgradedMajor()
    {
        return upgradedMajor(FBUtilities.getReleaseVersionString());
    }

    /**
     * {@link #upgradedMajor()} for the release {@code buildRelease} of a build, null or not a version when it is not
     * known.
     */
    @VisibleForTesting
    static int upgradedMajor(@Nullable String buildRelease)
    {
        CassandraVersion build = parse(buildRelease);
        return build == null ? HCD_20_MAJOR : build.major;
    }

    private void inspectCommitLog()
    {
        File directory = layout.commitLogDirectory;
        if (!directory.isDirectory())
        {
            findings.add(info("COMMITLOG", "no commit log directory at " + directory));
            return;
        }
        Map<Integer, Integer> versions = new TreeMap<>();
        try
        {
            for (File file : directory.listUnchecked(File::isFile))
            {
                Matcher matcher = COMMITLOG_FILE.matcher(file.name());
                if (!matcher.matches())
                    continue;
                try
                {
                    versions.merge(Integer.parseInt(matcher.group(1)), 1, Integer::sum);
                }
                catch (NumberFormatException e)
                {
                    versions.merge(-1, 1, Integer::sum);
                }
            }
        }
        catch (RuntimeException e)
        {
            findings.add(warning("COMMITLOG_VERSION", "cannot list the commit log directory " + directory + ": " +
                                                      e.getMessage()));
            return;
        }
        report.inputs.put("commitlog_segments_by_version", versions);
        Map<Integer, Integer> others = new TreeMap<>(versions);
        String message;
        if (dse51)
        {
            others.remove(DSE51_COMMITLOG_VERSION);
            message = "commit log segments of versions other than DSE's " + DSE51_COMMITLOG_VERSION;
        }
        else
        {
            // DSE 6 also replays the segments HCD 2.0 writes in the DSE 6 modes
            others.remove(DSE_COMMITLOG_VERSION);
            others.remove(DSE6_MODE_COMMITLOG_VERSION);
            message = "commit log segments of versions other than " + DSE_COMMITLOG_VERSION + " and " +
                      DSE6_MODE_COMMITLOG_VERSION + ", which DSE replays";
        }
        message += " (version: count): " + others;
        // DSE 5.1 refuses to replay them
        if (!others.isEmpty())
            findings.add(dse51 ? blocking("COMMITLOG_VERSION", message) : warning("COMMITLOG_VERSION", message));
    }

    private void inspectMetadataDirectory()
    {
        File directory = layout.metadataDirectory;
        File marker = new File(directory, DseUpgradeMarker.FILE_NAME);
        if (marker.exists())
            findings.add(info("MIXED_PHASE_MARKER", "the upgrade marker " + marker + " exists" +
                                                    (marker.length() == 0 ? " (empty)" : "")));
        File nodes = new File(directory, "nodes");
        Path importMarker = nodes.toPath().resolve(Dse6UpgradeNodesPersistence.IMPORT_MARKER_NAME);
        if (nodes.isDirectory() && isImportMarker(importMarker))
        {
            findings.add(info("NODE_RAN_HCD", "the metadata directory " + directory +
                                              " holds files of an earlier run of HCD 2.0"));
            if (!dse51)
                checkTruncationRecords();
        }
    }

    /** On a DSE 6 node that ran HCD 2.0: the truncation records of system.local that nodes/local lacks. */
    private void checkTruncationRecords()
    {
        TruncationRecordsRepair.Comparison comparison;
        try
        {
            comparison = TruncationRecordsRepair.compare(layout.dataDirectories, layout.metadataDirectory);
        }
        catch (TruncationRecordsRepair.Refusal e)
        {
            findings.add(blocking("TRUNCATION_RECORDS", "cannot compare the truncation records of system.local " +
                                                        "and nodes/local: " + e.getMessage()));
            return;
        }
        catch (IOException | RuntimeException | FSError e)
        {
            findings.add(blocking("TRUNCATION_RECORDS", "cannot compare the truncation records of system.local " +
                                                        "and nodes/local: " + rootCause(e)));
            return;
        }
        if (comparison.missing.isEmpty())
            return;
        List<String> tables = new ArrayList<>();
        comparison.missing.keySet().forEach(table -> tables.add(table.toString()));
        findings.add(blocking("TRUNCATION_RECORDS", "truncation records of system.local that nodes/local lacks, " +
                                                    "by table id: " + list(tables) + "; with the node stopped, " +
                                                    "dsepreflight --truncation-records copies them"));
    }

    /** Whether {@code marker} is a regular file, as HCD 2.0 reads the import marker. */
    private static boolean isImportMarker(Path marker)
    {
        try
        {
            return Files.readAttributes(marker, BasicFileAttributes.class).isRegularFile();
        }
        catch (NoSuchFileException e)
        {
            return false;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException("cannot tell whether " + marker + " exists: " + e, e);
        }
    }

    // ---- helpers ----

    /** The items in the order given, cut at {@link #LISTED}. */
    static String list(Collection<String> items)
    {
        if (items.size() <= LISTED)
            return String.join(", ", items);
        List<String> shown = new ArrayList<>(items).subList(0, LISTED);
        return String.join(", ", shown) + " and " + (items.size() - LISTED) + " more";
    }

    /** The message of the innermost cause of an error, which names what went wrong rather than what failed with it. */
    static String rootCause(Throwable e)
    {
        Throwable root = Throwables.getRootCause(e);
        // a damaged descriptor reads as the IOException it is
        String type = root instanceof DamagedHeader ? "IOException" : root.getClass().getSimpleName();
        return type + (root.getMessage() == null ? "" : ": " + root.getMessage());
    }

    @Nullable
    static CassandraVersion parse(@Nullable String release)
    {
        if (release == null)
            return null;
        try
        {
            return new CassandraVersion(release);
        }
        catch (RuntimeException e)
        {
            return null;
        }
    }

    /** Whether the directory {@code path} holds files; an absent one holds none. */
    private static boolean nonEmptyDirectory(Path path)
    {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(path))
        {
            return entries.iterator().hasNext();
        }
        catch (NoSuchFileException e)
        {
            return false;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    @Nullable
    private static String string(@Nullable UUID uuid)
    {
        return uuid == null ? null : uuid.toString();
    }

    @Nullable
    private static String address(@Nullable InetAddress address)
    {
        return address == null ? null : address.getHostAddress();
    }
}
