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

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.FileVisitor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Splitter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.SSTableIdFactory;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.DynamicEndpointSnitch;
import org.apache.cassandra.locator.Ec2Snitch;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.SnitchProperties;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.SchemaConstants;

/**
 * The startup checks of the upgrade from DSE 6, in the order the daemon runs them:
 * <ol>
 *     <li>before the commit log starts ({@link #beforeCommitLogStart}): outside the DSE 6 compatibility mode, refuse
 *     the start while DSE 6 peers may remain ({@link #checkDsePeersWithoutFlag});</li>
 *     <li>in the default list of {@link StartupChecks}, before the sstables are checked: load the record of DSE 6
 *     peers ({@link #loadDsePeersRecord}), then, in the mode, refuse files DSE 6 could not read after a rollback and
 *     write the upgrade marker ({@link #checkDse6Artefacts});</li>
 *     <li>in the default list, before the data center and rack checks: warn about EC2 names that differ from DSE's
 *     ({@link #checkDse6Ec2NamingScheme}).</li>
 * </ol>
 */
public final class DseStartupChecks
{
    private static final Logger logger = LoggerFactory.getLogger(DseStartupChecks.class);

    /** The newest big-format sstable version DSE 6 reads. */
    private static final String DSE_6_MAX_BIG_VERSION = "me";

    private DseStartupChecks()
    {
    }

    /**
     * Runs, before the commit log starts, the checks whose refusal must come before it writes anything:
     * {@link #checkDsePeersWithoutFlag}, which is not in the default list. {@link CassandraDaemon#setup} (and the
     * in-JVM test node) calls it before {@code CommitLog.start}, and so before {@link StartupChecks#verify}. The commit
     * log creates its first segments when it starts, of the version the storage compatibility mode writes, above the
     * 4.0 line with {@code storage_compatibility_mode: NONE} or {@code UPGRADING}. Left behind by a start refused
     * after that, they would refuse in turn the start in the mode of the DSE upgrade that the refusal names as its
     * remedy ({@link #checkDse6Artefacts} lists them as written without the mode), and a rollback to DSE would find
     * segments of a version that no start in the mode writes. The check reads only files of the metadata directory and
     * needs nothing that the commit log or the other checks set up.
     */
    public static void beforeCommitLogStart(StartupChecksOptions options) throws StartupException
    {
        checkDsePeersWithoutFlag.execute(options);
    }

    /**
     * Outside the DSE 6 compatibility mode, refuses to start while the DSE 6 upgrade marker is present or
     * while the node's own record of DSE 6 peers ({@link DsePeersRecord}) is not empty: DSE peers may still be in the
     * cluster, and a node without the mode cannot talk to them. These two files are the only sources of truth here;
     * no guess is made from release versions. The record is what this node persisted the last time it ran: the
     * startup checks run before gossip and before any connection, so no live messaging version is known yet. The check
     * fails closed: a marker whose presence cannot be determined, or a record that cannot be read, refuses the start
     * as well.
     */
    public static final StartupCheck checkDsePeersWithoutFlag = new StartupCheck()
    {
        // not in the default list: run before the commit log starts, by beforeCommitLogStart
        @Override
        public void execute(StartupChecksOptions options) throws StartupException
        {
            if (DseCompat.enabled())
                return;
            boolean marker = DseUpgradeMarker.exists();
            List<String> dsePeers = Collections.emptyList();
            String recordProblem = null;
            try
            {
                dsePeers = DsePeersRecord.persistedPeers();
            }
            catch (IOException | RuntimeException e)
            {
                // a record that cannot be read may list DSE peers: fail closed, and say so
                recordProblem = String.valueOf(e);
            }
            boolean record = !dsePeers.isEmpty() || recordProblem != null;
            if (!marker && !record)
                return;
            // DseUpgradeMarker.exists() counts a marker whose presence cannot be checked as present: say so rather
            // than claim it is there
            boolean markerChecked = !marker || Files.exists(DseUpgradeMarker.path());
            List<String> evidence = new ArrayList<>(2);
            if (marker)
                evidence.add("the DSE 6 upgrade marker " + DseUpgradeMarker.path() +
                             (markerChecked ? " is present" : " may be present (its presence cannot be checked)"));
            if (record)
                evidence.add("the record of DSE 6 peers " + DsePeersRecord.path() +
                             (recordProblem == null ? " listing " + dsePeers + " is present"
                                                    : " cannot be read (" + recordProblem + ')'));
            String found = String.join(" and ", evidence);
            if (CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS.getBoolean())
            {
                logger.warn("{} but ignored ({}=true); DSE 6 peers, if any, will be unreachable",
                            Character.toUpperCase(found.charAt(0)) + found.substring(1),
                            CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS.getKey());
                return;
            }
            StringBuilder remedy = new StringBuilder();
            if (marker)
                remedy.append(markerChecked ? "once every node runs this software, delete the marker"
                                            : "make the metadata directory readable so that the marker can be checked");
            if (recordProblem != null)
                remedy.append(marker ? "; " : "").append("make the record readable");
            else if (!dsePeers.isEmpty())
            {
                remedy.append(marker ? "; " : "")
                      .append("the record empties itself once this node has seen every listed peer at messaging ")
                      .append("version 4.0 or later ")
                      .append("(run once more with storage_compatibility_mode DSE_6_8 or DSE_6_9 after the last ")
                      .append("upgrade); delete it by hand only after checking that the listed ")
                      .append("peers have left the cluster");
                List<String> notAddresses = new ArrayList<>();
                for (String entry : dsePeers)
                {
                    if (DsePeersRecord.parseEntry(entry) == null)
                        notAddresses.add(entry);
                }
                // such lines never leave the record by themselves
                if (!notAddresses.isEmpty())
                    remedy.append("; the entries ").append(notAddresses)
                          .append(" are not addresses with port (<ip>:<port>) and must be removed from it by hand");
            }
            // a configuration refusal whatever the evidence, an unreadable record included: the start outside the mode
            // is what is refused, and the mode is one of its remedies (loadDsePeersRecord, which cannot do without the
            // record, reports the same file as a disk state error)
            String ignoreKey = CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS.getKey();
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       String.format("storage_compatibility_mode is %s but %s: " +
                                                     "DSE 6 peers may still be in the cluster. Set " +
                                                     "storage_compatibility_mode: DSE_6_8 or DSE_6_9, or %s, " +
                                                     "or start with -D%s=true",
                                                     DatabaseDescriptor.getStorageCompatibilityMode(), found, remedy,
                                                     ignoreKey));
        }
    };

    /**
     * In the DSE 6 mode, loads the record of DSE 6 peers persisted by the previous run ({@link DsePeersRecord})
     * before any connection is made, so that a DSE peer that stays down during this run is not forgotten.
     */
    public static final StartupCheck loadDsePeersRecord = new StartupCheck()
    {
        @Override
        public void execute(StartupChecksOptions options) throws StartupException
        {
            try
            {
                DsePeersRecord.loadAtStartup();
            }
            catch (IOException | RuntimeException e)
            {
                throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                           "Unable to read the record of DSE 6 peers " + DsePeersRecord.path() +
                                           "; make it readable (it lists the DSE 6 peers of the last run)", e);
            }
        }
    };

    /**
     * In the DSE 6 compatibility mode, refuses to start if the data directories or the commit log
     * directory hold a file that shows the node already ran without the mode:
     * <ul>
     *     <li>trie ({@code bti}) sstables of a version newer than {@code bb};</li>
     *     <li>big-format sstables of a version newer than {@code me};</li>
     *     <li>sstables of any other format;</li>
     *     <li>sstables with a non-numeric identifier (UUID or ULID): DSE 6 only parses numeric generations;</li>
     *     <li>commit log segments of a version above the 4.0 line, other than DSE's own {@code 680}.</li>
     * </ul>
     * The sstables listed are files a DSE 6 node could not read correctly, or at all, after a rollback of this node,
     * which would then only be possible from a snapshot. Snapshots and backups are not inspected. The commit log rule
     * only detects a run without the mode: DSE 6 cannot replay the version 7 segments this node writes in the mode
     * either, so the commit log, like the hints, is out of the scope of this check and is dealt with by the rollback
     * procedure (drain, then delete). Paxos v2 state is not looked for: a run without the mode that wrote it also
     * wrote trie sstables newer than {@code bb}, which are refused.
     * <p>
     * The sstable files are classified from the tokens of their names (version, identifier, format), not through
     * {@link Descriptor}: in this mode the trie format is initialised at version {@code bb} and big at the
     * {@code HCD_1} version, so {@link Descriptor} rejects a newer file as unreadable by this node before it could be
     * classified. For the same reason this check runs before {@link StartupChecks#checkSSTablesFormat}: the operator
     * gets the DSE-specific explanation rather than a request to run upgradesstables.
     * <p>
     * Once every check has passed, {@link StartupCheck#postAction} writes the upgrade marker (see
     * {@link DseUpgradeMarker}), so that a later start without the mode is refused by
     * {@link #checkDsePeersWithoutFlag}.
     * <p>
     * The check is a {@code non_configurable_check} on purpose, like {@link #checkDsePeersWithoutFlag}: it only
     * fires in the DSE 6 mode, and an operator must not be able to switch the rollback guarantee off from the
     * yaml in the middle of the upgrade.
     */
    public static final StartupCheck checkDse6Artefacts = new StartupCheck()
    {
        @Override
        public void execute(StartupChecksOptions options) throws StartupException
        {
            if (!DseCompat.enabled())
                return;

            List<String> unreadableByDse = new ArrayList<>();
            walkSSTableFiles(file -> {
                if (isSSTableUnreadableByDse6(file.name()))
                    unreadableByDse.add(file.toString());
            });

            File commitLogDirectory = DatabaseDescriptor.getCommitLogLocation();
            if (commitLogDirectory.exists())
            {
                File[] segments = commitLogDirectory.tryList();
                if (segments == null)
                    throw new StartupException(3, "Unable to verify commit log segments on disk: cannot list " +
                                                  commitLogDirectory);
                for (File segment : segments)
                {
                    if (isCommitLogSegmentWrittenWithoutDse6Mode(segment.name()))
                        unreadableByDse.add(segment.toString());
                }
            }

            if (!unreadableByDse.isEmpty())
                throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                           "cannot enter storage_compatibility_mode " +
                                           DatabaseDescriptor.getStorageCompatibilityMode() + ": the node already " +
                                           "ran without it, these files could not be read correctly, or at all, by " +
                                           "DSE 6 after a rollback: " +
                                           Joiner.on(", ").join(unreadableByDse) +
                                           ". Restore the node from its pre-upgrade snapshot. Deleting these " +
                                           "files instead loses this node's copy of their data: do it only if that " +
                                           "data is replicated on other nodes, and repair the node once the " +
                                           "compatibility mode is dropped");
        }

        @Override
        public void postAction(StartupChecksOptions options)
        {
            if (DseCompat.enabled())
                writeUpgradeMarker(DseUpgradeMarker::writeIfAbsent);
        }
    };

    /** Creates the upgrade marker if it is absent; returns true if this call created it. */
    @VisibleForTesting
    interface UpgradeMarkerWrite
    {
        boolean writeIfAbsent() throws IOException;
    }

    /** Writes the upgrade marker with {@code write} and logs the outcome; a failure is logged, not thrown. */
    @VisibleForTesting
    static void writeUpgradeMarker(UpgradeMarkerWrite write)
    {
        try
        {
            if (write.writeIfAbsent())
                logger.info("Wrote the DSE 6 upgrade marker {}", DseUpgradeMarker.path());
        }
        catch (IOException | RuntimeException | FSError e)
        {
            if (Files.exists(DseUpgradeMarker.path()))
                logger.warn("Unable to write the content of the DSE 6 upgrade marker {}; the file exists, which " +
                            "is all that matters: a later start without storage_compatibility_mode DSE_6_8 or " +
                            "DSE_6_9 is refused while it does",
                            DseUpgradeMarker.path(), e);
            else
                logger.error("Unable to write the DSE 6 upgrade marker {}: unless the file exists, a later start " +
                             "without storage_compatibility_mode DSE_6_8 or DSE_6_9 will not be refused while DSE 6 " +
                             "peers may remain; create it by hand",
                             DseUpgradeMarker.path(), e);
        }
    }

    /**
     * Whether {@code fileName}, an sstable component name {@code <version>-<id>-<format>-<component>}, is one DSE 6
     * could not read: one without a numeric generation, or of a format and version DSE 6 does not read
     * ({@link #isSSTableVersionUnreadableByDse6}).
     * A name that does not have the four parts, or whose version or identifier does not parse, is not classified
     * here; {@link StartupChecks#checkSSTablesFormat} reports it.
     */
    @VisibleForTesting
    static boolean isSSTableUnreadableByDse6(String fileName)
    {
        List<String> tokens = Splitter.on(Descriptor.FILENAME_SEPARATOR).splitToList(fileName);
        if (tokens.size() != 4)
            return false;

        String version = tokens.get(0);
        if (!Version.validate(version))
            return false;

        SSTableId id;
        try
        {
            id = SSTableIdFactory.instance.fromString(tokens.get(1));
        }
        catch (RuntimeException e)
        {
            return false;
        }
        if (!(id instanceof SequenceBasedSSTableId))
            return true;

        return isSSTableVersionUnreadableByDse6(tokens.get(2), version);
    }

    /**
     * Whether DSE 6 could not read sstables of {@code format} at {@code version}: it reads trie up to {@code bb}, big
     * up to {@code me}.
     */
    public static boolean isSSTableVersionUnreadableByDse6(String format, String version)
    {
        if (BtiFormat.NAME.equals(format))
            return version.compareTo(DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION) > 0;
        if (BigFormat.NAME.equals(format))
            return version.compareTo(DSE_6_MAX_BIG_VERSION) > 0;
        return true;
    }

    /**
     * Whether {@code fileName} is a commit log segment written by a run without the DSE 6 mode: a version above the
     * 4.0 line other than DSE's own. It is not a readability rule: DSE 6 cannot replay version 7 either, which is what
     * this node writes in the mode. A name {@link CommitLogDescriptor} does not parse (a legacy segment without a
     * version, a number out of range) is not classified here; the commit log replay reports it.
     */
    @VisibleForTesting
    static boolean isCommitLogSegmentWrittenWithoutDse6Mode(String fileName)
    {
        if (!CommitLogDescriptor.isValid(fileName))
            return false;

        int version;
        try
        {
            version = CommitLogDescriptor.fromFileName(fileName).version();
        }
        catch (RuntimeException e)
        {
            return false;
        }
        return version > CommitLogDescriptor.VERSION_40 && version != CommitLogDescriptor.VERSION_DSE_68;
    }

    /**
     * In the DSE 6 mode, warns when the snitch is {@link Ec2Snitch} (or {@code Ec2MultiRegionSnitch}) with the
     * standard EC2 names ({@code ec2_naming_scheme=standard}, the default): DSE 6 has no such setting and always used
     * the legacy names ({@code us-east} and {@code 1a} for the zone {@code us-east-1a}), so a node that ran DSE gets
     * another data center and rack, and {@link StartupChecks#checkDatacenter} and {@link StartupChecks#checkRack},
     * which run next, refuse its start unless {@code cassandra.ignore_dc} and {@code cassandra.ignore_rack} are set
     * ({@code Ec2Snitch.validate} would refuse it later too). A warning, not a refusal: those checks already refuse a
     * node whose names changed; this one says why, and what to set, before them.
     */
    public static final StartupCheck checkDse6Ec2NamingScheme = new StartupCheck()
    {
        @Override
        public void execute(StartupChecksOptions options)
        {
            if (!DseCompat.enabled())
                return;
            IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
            if (snitch instanceof DynamicEndpointSnitch)
                snitch = ((DynamicEndpointSnitch) snitch).subsnitch;
            if (!(snitch instanceof Ec2Snitch) || ((Ec2Snitch) snitch).usesLegacyNaming())
                return;
            logger.warn("DSE 6 compatibility mode: {} names this node's data center {} and rack {} with " +
                        "ec2_naming_scheme=standard, the default; DSE 6 always used the legacy EC2 names (data " +
                        "center us-east and rack 1a for the zone us-east-1a), so the data center and rack checks " +
                        "refuse the start of a node that ran DSE, unless cassandra.ignore_dc and " +
                        "cassandra.ignore_rack are set. Set ec2_naming_scheme=legacy in {}, with the dc_suffix of " +
                        "DSE's cassandra-rackdc.properties when it sets one",
                        snitch.getClass().getSimpleName(), snitch.getLocalDatacenter(), snitch.getLocalRack(),
                        SnitchProperties.RACKDC_PROPERTY_FILENAME);
        }
    };

    /**
     * Walks every data directory and hands each file with the sstable extension to {@code onSSTableFile}, skipping
     * snapshots, backups, the commit log, saved caches and hints directories (any of them may be nested in a data
     * directory) and the directories of {@code system} tables this software does not know, which hold what DSE itself
     * wrote ({@link StartupChecks#checkSSTablesFormat} logs them).
     */
    private static void walkSSTableFiles(Consumer<File> onSSTableFile) throws StartupException
    {
        Set<String> nonSSTablePaths = new HashSet<>();
        nonSSTablePaths.add(FileUtils.getCanonicalPath(DatabaseDescriptor.getCommitLogLocation()));
        nonSSTablePaths.add(FileUtils.getCanonicalPath(DatabaseDescriptor.getSavedCachesLocation()));
        nonSSTablePaths.add(FileUtils.getCanonicalPath(DatabaseDescriptor.getHintsDirectory()));

        FileVisitor<Path> sstableVisitor = new SimpleFileVisitor<Path>()
        {
            @Override
            public FileVisitResult visitFile(Path path, BasicFileAttributes attrs)
            {
                File file = new File(path);
                if (Descriptor.isValidFile(file))
                    onSSTableFile.accept(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs)
            {
                String name = dir.getFileName().toString();
                return (isUnknownSystemTableDirectory(dir)
                        || name.equals(Directories.SNAPSHOT_SUBDIR)
                        || name.equals(Directories.BACKUPS_SUBDIR)
                        || nonSSTablePaths.contains(PathUtils.toCanonicalPath(dir).toString()))
                       ? FileVisitResult.SKIP_SUBTREE
                       : FileVisitResult.CONTINUE;
            }
        };

        for (File dataDir : DatabaseDescriptor.getAllDataFileLocations())
        {
            try
            {
                Files.walkFileTree(dataDir.toPath(), sstableVisitor);
            }
            catch (IOException e)
            {
                throw new StartupException(3, "Unable to verify sstable files on disk", e);
            }
        }
    }

    /** Whether {@code dir} is the directory of a table of the {@code system} keyspace this software does not know. */
    private static boolean isUnknownSystemTableDirectory(Path dir)
    {
        String[] nameParts = FileUtils.getCanonicalPath(new File(dir)).split(java.io.File.separator);
        if (nameParts.length < 2)
            return false;

        String tablePart = nameParts[nameParts.length - 1];
        String ksPart = nameParts[nameParts.length - 2];
        if (tablePart.contains("-"))
            tablePart = tablePart.split("-")[0];
        return ksPart.equals(SchemaConstants.SYSTEM_KEYSPACE_NAME)
               && !SystemKeyspace.ALL_TABLE_NAMES.contains(tablePart);
    }
}
