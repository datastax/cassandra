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
import java.nio.file.Path;
import java.util.ArrayList;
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

import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.CommitLogReadHandler;
import org.apache.cassandra.db.commitlog.CommitLogReader;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.SchemaConstants;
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
 * The rollback check ({@code --rollback-check}): whether a drained node of HCD 2.0 in {@code DSE_5_1} mode can go
 * back to DSE 5.1.51 with the files HCD 2.0 left, before the restore of {@code system} and {@code system_schema}.
 * It blocks on what DSE 5.1.51 could not start on, would lose or misread, or what the check cannot tell; it lists
 * what the rollback removes and keeps. It reads file names, hints files ({@link Dse51HintsFileCheck}), commit log
 * entries (counted, only their first table id decoded) and
 * {@code system.local}/{@code system.peers}/{@code system.batches} from scratch copies, and never writes to the node's
 * files.
 */
final class Dse51RollbackInspection
{
    /** The tables of DSE 5.1.51's {@code system_schema}, each of which the restore takes from the snapshot. */
    private static final List<String> DSE_51_SCHEMA_TABLES = List.of("keyspaces", "tables", "columns",
                                                                     "dropped_columns", "triggers", "views", "types",
                                                                     "functions", "aggregates", "indexes");
    private static final String SNAPSHOT_PREFIX = PaxosRollback.SNAPSHOT_PREFIX;
    private static final Pattern TRANSACTION_LOG = Pattern.compile(".*_txn_.*\\.log");
    /** An SAI component: {@code SAI+} in its name, or {@code SAI_} for version aa. */
    private static final Pattern SAI_COMPONENT = Pattern.compile(".*-SAI[+_][^-]*");
    static final Path DEFAULT_SAVED_CACHES = NodeLayout.DSE_STORAGE_DIR.resolve("saved_caches");
    /** The tables of {@code system} a refused start writes that the restore replaces or DSE 5.1 does not have. */
    private static final Set<TableId> REPLACED_BY_THE_RESTORE = systemTables(SystemKeyspace.LOCAL,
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

    Dse51RollbackInspection(NodeLayout layout, @Nullable String snapshot, @Nullable File savedCachesOption)
    {
        this.layout = layout;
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
        guarded("system.batches", this::checkBatches);
        guarded("the snapshot", this::checkSnapshot);
        guarded("the commit log directory", this::checkCommitLog);
        guarded("the hints directory", this::checkHints);
        guarded("the saved caches directory", this::listSavedCaches);
        guarded("the metadata directory", this::checkMetadataDirectory);
        report.inputs.put("to_remove", toRemove);
        report.inputs.put("kept", kept);
        if (!toRemove.isEmpty())
            findings.add(info("ROLLBACK_REMOVES", "files the rollback removes before DSE 5.1 starts: " +
                                                  list(toRemove)));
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

    // ---- the batchlog ----

    /**
     * The batches of {@code system.batches} in the data directories, whose files the restore of {@code system}
     * replaces with the snapshot's: a drain does not replay the batchlog, so a batch HCD 2.0 still holds (as
     * coordinator, or for another one) would not be replayed.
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
            findings.add(blocking("PENDING_BATCHES", "batches in system.batches, which the drain does not replay " +
                                                     "and the restore replaces: " + batches[0]));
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

    /** Counts the entries of a segment whose checksums pass, but for those {@link #replacedByTheRestore}. */
    private static final class EntryCounter extends CommitLogReader
    {
        int entries;

        @Override
        protected void readMutation(CommitLogReadHandler handler, byte[] inputBuffer, int size,
                                    CommitLogPosition minPosition, int entryLocation, CommitLogDescriptor desc)
        {
            if (!replacedByTheRestore(inputBuffer, size))
                entries++;
        }
    }

    /** Whether a commit log entry is a mutation of one table of {@link #REPLACED_BY_THE_RESTORE}, by its table id. */
    private static boolean replacedByTheRestore(byte[] entry, int size)
    {
        try (DataInputBuffer in = new DataInputBuffer(entry, 0, size))
        {
            return in.readUnsignedVInt32() == 1 && REPLACED_BY_THE_RESTORE.contains(TableId.deserialize(in));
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
            findings.add(blocking("COMMITLOG_UNFLUSHED", "commit log segments holding mutations the restore does " +
                                                         "not replace (count), so the node was not drained after " +
                                                         "they were written: " + list(withMutations)));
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
