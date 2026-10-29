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
import org.apache.cassandra.exceptions.ConfigurationException;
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
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.SchemaConstants;

/**
 * The startup checks of the upgrade from DSE 6, in the order the daemon runs them:
 * <ol>
 *     <li>before the commit log starts ({@link #beforeCommitLogStart}): outside the DSE 6 compatibility mode, refuse
 *     the start while DSE 6 peers may remain ({@link #checkDsePeersWithoutFlag});</li>
 *     <li>in the default list of {@link StartupChecks}, before the sstables are checked: in the mode, refuse files
 *     DSE 6 could not read after a rollback and write the upgrade marker ({@link #checkDse6Artefacts}).</li>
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
     * Runs {@link #checkDsePeersWithoutFlag} before {@code CommitLog.start}: segments written by a refused start would
     * in turn refuse the start in the DSE 6 mode and could not be replayed by DSE after a rollback.
     */
    public static void beforeCommitLogStart(StartupChecksOptions options) throws StartupException
    {
        checkDsePeersWithoutFlag.execute(options);
    }

    /** Outside the DSE 6 mode, refuses to start while the upgrade marker exists or cannot be checked. */
    public static final StartupCheck checkDsePeersWithoutFlag = new StartupCheck()
    {
        @Override
        public void execute(StartupChecksOptions options) throws StartupException
        {
            if (DseCompat.enabled() || !DseUpgradeMarker.exists())
                return;
            String ignoreKey = CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS.getKey();
            if (CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS.getBoolean())
            {
                logger.warn("Ignoring the DSE 6 upgrade marker {} ({}=true): DSE 6 peers, if any, are unreachable",
                            DseUpgradeMarker.path(), ignoreKey);
                return;
            }
            String message = String.format("storage_compatibility_mode is %s but the DSE 6 upgrade marker %s exists " +
                                           "or cannot be checked: check or delete it once every node runs this " +
                                           "software, or set -D%s=true",
                                           DatabaseDescriptor.getStorageCompatibilityMode(), DseUpgradeMarker.path(),
                                           ignoreKey);
            throw new StartupException(StartupException.ERR_WRONG_CONFIG, message);
        }
    };

    /**
     * In the DSE 6 compatibility mode, refuses to start when the DSE version this node is to gossip to
     * DSE nodes ({@code cassandra.storage_compatibility_mode.dse_version}) is not one it may gossip, before the node
     * contacts any peer, and warns when it gossips none (see {@link DseCompat#gossipedDseVersion}).
     */
    public static final StartupCheck checkDse6GossipedDseVersion = new StartupCheck()
    {
        @Override
        public void execute(StartupChecksOptions options) throws StartupException
        {
            if (!DseCompat.enabled())
                return;
            String dseVersion;
            try
            {
                dseVersion = DseCompat.gossipedDseVersion();
            }
            catch (ConfigurationException e)
            {
                throw new StartupException(StartupException.ERR_WRONG_CONFIG, e.getMessage());
            }
            if (dseVersion == null)
                logger.warn("This node gossips no DSE version to DSE nodes ({}={}): DSE nodes that stored one for it when it ran DSE send it " +
                            "the range reads of storage-attached index queries with a verb it cannot receive, unless they run with " +
                            "-Ddse.disable_endpoint_group_range_reads=true",
                            CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_DSE_VERSION.getKey(), DseCompat.NO_DSE_VERSION);
        }
    };

    /**
     * In the DSE 6 mode, refuses files DSE 6 could not read after a rollback, then writes the upgrade marker.
     * Not configurable on purpose: the rollback guarantee must not be switched off from the yaml mid-upgrade.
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
                                           "ran without it; DSE 6 could not read these files after a rollback: " +
                                           Joiner.on(", ").join(unreadableByDse) +
                                           ". Restore the node from its pre-upgrade snapshot");
        }

        @Override
        public void postAction(StartupChecksOptions options)
        {
            if (DseCompat.enabled())
                writeUpgradeMarker();
        }
    };

    /** Writes the upgrade marker if it is absent and logs the outcome; a failure is logged, not thrown. */
    private static void writeUpgradeMarker()
    {
        try
        {
            if (DseUpgradeMarker.writeIfAbsent())
                logger.info("Wrote the DSE 6 upgrade marker {}", DseUpgradeMarker.path());
        }
        catch (IOException | RuntimeException | FSError e)
        {
            if (Files.exists(DseUpgradeMarker.path()))
                logger.warn("Unable to write the content of the DSE 6 upgrade marker {}; the file exists, which " +
                            "is all that matters", DseUpgradeMarker.path(), e);
            else
                logger.error("Unable to write the DSE 6 upgrade marker {}: create it by hand, or a later start " +
                             "without the DSE 6 mode is not refused", DseUpgradeMarker.path(), e);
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
     * Hands each sstable file of the data directories to {@code onSSTableFile}, skipping snapshots, backups, the other
     * node directories and the directories of {@code system} tables this software does not know.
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
