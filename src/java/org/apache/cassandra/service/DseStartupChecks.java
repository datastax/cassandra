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
import java.nio.file.FileSystemLoopException;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.FileVisitor;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Splitter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.CassandraAuthorizer;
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
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.SyncUtil;

/**
 * The startup checks of the upgrade from DSE, in the order the daemon runs them:
 * <ol>
 *     <li>before the commit log starts ({@link #beforeCommitLogStart}): outside the DSE modes, refuse the start while
 *     DSE peers may remain, and in a DSE mode with the marker of the other release
 *     ({@link #checkDsePeersWithoutFlag});</li>
 *     <li>in the default list of {@link StartupChecks}, before the sstables are checked: in a DSE mode, refuse files
 *     the node wrote without it and write the upgrade marker ({@link #checkDseArtefacts}).</li>
 * </ol>
 */
public final class DseStartupChecks
{
    private static final Logger logger = LoggerFactory.getLogger(DseStartupChecks.class);

    /** The newest big-format sstable version DSE 6 reads. */
    private static final String DSE_6_MAX_BIG_VERSION = "me";

    /** Accepted in {@code DSE_5_1}: the nb and oa of earlier builds, which nodetool upgradesstables rewrites at me. */
    private static final String DSE_5_1_MAX_BIG_VERSION = "oa";

    private DseStartupChecks()
    {
    }

    /**
     * Runs {@link #checkDsePeersWithoutFlag} before {@code CommitLog.start}: segments written by a refused start would
     * in turn refuse the start in a DSE mode and could not be replayed by DSE after a rollback.
     */
    public static void beforeCommitLogStart(StartupChecksOptions options) throws StartupException
    {
        checkDsePeersWithoutFlag.execute(options);
    }

    /**
     * Outside the DSE modes, refuses to start while the upgrade marker is known to exist (a marker whose presence
     * cannot be determined, the metadata directory cannot be searched, only gets a warning); in a DSE mode, refuses a
     * marker that names the other DSE release.
     */
    public static final StartupCheck checkDsePeersWithoutFlag = new StartupCheck()
    {
        @Override
        public void execute(StartupChecksOptions options) throws StartupException
        {
            StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
            if (mode.isDse())
            {
                checkMarkerRelease(DseCompatibilityConfig.dseRelease(mode));
                return;
            }
            // Files.exists and Files.notExists are both false when the lookup fails
            if (Files.notExists(DseUpgradeMarker.path()))
                return;
            if (!DseUpgradeMarker.exists())
            {
                logger.warn("Unable to check for the DSE upgrade marker {}: the start with " +
                            "storage_compatibility_mode {} is not refused by it", DseUpgradeMarker.path(),
                            DatabaseDescriptor.getStorageCompatibilityMode());
                return;
            }
            String ignoreKey = CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS.getKey();
            if (CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_IGNORE_DSE_PEERS.getBoolean())
            {
                logger.warn("Ignoring the DSE upgrade marker {} ({}=true): DSE peers, if any, are unreachable",
                            DseUpgradeMarker.path(), ignoreKey);
                return;
            }
            String message = String.format("storage_compatibility_mode is %s but the DSE upgrade marker %s exists: " +
                                           "delete it once every node runs this software, or set -D%s=true",
                                           DatabaseDescriptor.getStorageCompatibilityMode(), DseUpgradeMarker.path(),
                                           ignoreKey);
            throw new StartupException(StartupException.ERR_WRONG_CONFIG, message);
        }
    };

    /**
     * Refuses a marker whose content names another release than {@code release}; a missing one is not checked, and
     * one that cannot be read only gets a warning.
     */
    private static void checkMarkerRelease(String release) throws StartupException
    {
        String content;
        try
        {
            content = Files.readString(DseUpgradeMarker.path());
        }
        catch (NoSuchFileException e)
        {
            return;
        }
        catch (IOException | RuntimeException e)
        {
            logger.warn("Unable to read the DSE upgrade marker {} ({}): the release it names is not checked",
                        DseUpgradeMarker.path(), e.toString());
            return;
        }
        if (content.startsWith("DSE ") && !content.startsWith(release + ' '))
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       String.format("The DSE upgrade marker %s is not of %s: set the " +
                                                     "storage_compatibility_mode of the release it names",
                                                     DseUpgradeMarker.path(), release));
    }

    /** In a DSE mode, refuses a DSE version this node may not gossip ({@link DseCompat#gossipedDseVersion}). */
    public static final StartupCheck checkGossipedDseVersion = new StartupCheck()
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
                logger.warn("This node gossips no DSE version ({}={}): the index range reads of DSE nodes to it fail " +
                            "unless they run with -Ddse.disable_endpoint_group_range_reads=true",
                            CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_DSE_VERSION.getKey(),
                            DseCompat.NO_DSE_VERSION);
        }
    };

    /** In a DSE mode, refuses files the node wrote without it, then writes the upgrade marker; not configurable. */
    public static final StartupCheck checkDseArtefacts = new StartupCheck()
    {
        @Override
        public void execute(StartupChecksOptions options) throws StartupException
        {
            StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
            if (!mode.isDse())
                return;

            List<String> unreadableByDse = new ArrayList<>();
            walkSSTableFiles(file -> {
                if (isSSTableRefused(file.name(), mode))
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
                    if (isCommitLogSegmentRefused(segment.name(), mode))
                        unreadableByDse.add(segment.toString());
                }
            }

            if (!unreadableByDse.isEmpty())
                throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                           "cannot enter storage_compatibility_mode " + mode + ": the node " +
                                           "already ran without it; " + DseCompatibilityConfig.dseRelease(mode) +
                                           " could not read these files after a rollback: " +
                                           Joiner.on(", ").join(unreadableByDse) +
                                           ". Restore the node from its pre-upgrade snapshot");
            if (mode.isDse51())
                writeResourceIndexFillOwed();
        }

        @Override
        public void postAction(StartupChecksOptions options)
        {
            StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
            if (mode.isDse())
                writeUpgradeMarker(DseCompatibilityConfig.dseRelease(mode));
        }
    };

    /** Writes {@link CassandraAuthorizer#resourceIndexFillOwed()} if it is absent: a failure refuses the start. */
    private static void writeResourceIndexFillOwed() throws StartupException
    {
        Path owed = CassandraAuthorizer.resourceIndexFillOwed();
        try
        {
            if (Files.exists(owed))
                return;
            PathUtils.createDirectoriesIfNotExists(owed.getParent());
            Files.createFile(owed);
            SyncUtil.trySyncDir(new File(owed.getParent()));
        }
        catch (IOException | RuntimeException | FSError e)
        {
            throw new StartupException(StartupException.ERR_WRONG_DISK_STATE,
                                       "Unable to write " + owed + ", which makes the node fill " +
                                       AuthKeyspace.RESOURCE_ROLE_INDEX + " with the grants of DSE 5.1", e);
        }
    }

    /** Writes the upgrade marker if it is absent and logs the outcome; a failure is logged, not thrown. */
    private static void writeUpgradeMarker(String release)
    {
        try
        {
            if (DseUpgradeMarker.writeIfAbsent(release))
                logger.info("Wrote the {} upgrade marker {}", release, DseUpgradeMarker.path());
        }
        catch (IOException | RuntimeException | FSError e)
        {
            if (Files.exists(DseUpgradeMarker.path()))
                logger.warn("Unable to write the content of the {} upgrade marker {}: write the line '{} upgrade " +
                            "in progress' into it, or a start in the mode of the other DSE release is not refused",
                            release, DseUpgradeMarker.path(), release, e);
            else
                logger.error("Unable to write the {} upgrade marker {}: create it by hand, or a later start " +
                             "without the {} mode is not refused", release, DseUpgradeMarker.path(), release, e);
        }
    }

    /**
     * Whether {@code fileName}, an sstable component name {@code <version>-<id>-<format>-<component>}, is one the DSE
     * {@code mode} never writes: one without a numeric generation, or of a format and version the mode does not write
     * ({@link #isSSTableVersionRefused}). A name that does not parse is left to
     * {@link StartupChecks#checkSSTablesFormat}.
     */
    @VisibleForTesting
    static boolean isSSTableRefused(String fileName, StorageCompatibilityMode mode)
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

        return isSSTableVersionRefused(tokens.get(2), version, mode);
    }

    /**
     * Whether the DSE {@code mode} never writes sstables of {@code format} at {@code version}: in DSE 6 trie up to
     * {@code bb}, big up to {@code me}; in DSE 5.1 big up to {@code oa}.
     */
    public static boolean isSSTableVersionRefused(String format, String version, StorageCompatibilityMode mode)
    {
        if (BigFormat.NAME.equals(format))
            return version.compareTo(mode.isDse6() ? DSE_6_MAX_BIG_VERSION : DSE_5_1_MAX_BIG_VERSION) > 0;
        if (BtiFormat.NAME.equals(format) && mode.isDse6())
            return version.compareTo(DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION) > 0;
        return true;
    }

    /**
     * Whether {@code fileName} is a commit log segment written without the DSE {@code mode}: a version above the 4.0
     * line other than DSE 6's own in DSE 6. Not a readability rule: DSE cannot replay version 7, written in the mode.
     * A name {@link CommitLogDescriptor} does not parse is left to the commit log replay.
     */
    @VisibleForTesting
    static boolean isCommitLogSegmentRefused(String fileName, StorageCompatibilityMode mode)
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
        return version > CommitLogDescriptor.VERSION_40
               && !(mode.isDse6() && version == CommitLogDescriptor.VERSION_DSE_68);
    }

    /**
     * Hands each sstable file of the data directories to {@code onSSTableFile}, skipping snapshots, backups, the other
     * node directories and the directories of {@code system} tables this software does not know. Symlinks to
     * directories are followed, the data directories included; the snapshot, backup and table names are the configured
     * ones, and a table directory is two levels below a data directory.
     */
    private static void walkSSTableFiles(Consumer<File> onSSTableFile) throws StartupException
    {
        Set<String> nonSSTablePaths = new HashSet<>();
        nonSSTablePaths.add(FileUtils.getCanonicalPath(DatabaseDescriptor.getCommitLogLocation()));
        nonSSTablePaths.add(FileUtils.getCanonicalPath(DatabaseDescriptor.getSavedCachesLocation()));
        nonSSTablePaths.add(FileUtils.getCanonicalPath(DatabaseDescriptor.getHintsDirectory()));
        Set<Path> dataRoots = new HashSet<>();
        for (File dataDir : DatabaseDescriptor.getAllDataFileLocations())
            dataRoots.add(dataDir.toPath());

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
                return (isUnknownSystemTableDirectory(dir, dataRoots)
                        || name.equals(Directories.SNAPSHOT_SUBDIR)
                        || name.equals(Directories.BACKUPS_SUBDIR)
                        || nonSSTablePaths.contains(PathUtils.toCanonicalPath(dir).toString()))
                       ? FileVisitResult.SKIP_SUBTREE
                       : FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFileFailed(Path path, IOException e) throws IOException
            {
                // a symlink back to one of its own parent directories
                if (!(e instanceof FileSystemLoopException))
                    throw e;
                logger.warn("Not inspecting {} for DSE sstables: it is a symlink cycle", path);
                return FileVisitResult.CONTINUE;
            }
        };

        for (File dataDir : DatabaseDescriptor.getAllDataFileLocations())
        {
            try
            {
                Files.walkFileTree(dataDir.toPath(), EnumSet.of(FileVisitOption.FOLLOW_LINKS), Integer.MAX_VALUE,
                                   sstableVisitor);
            }
            catch (IOException e)
            {
                throw new StartupException(3, "Unable to verify sstable files on disk", e);
            }
        }
    }

    /**
     * Whether {@code dir}, two levels below one of {@code dataRoots}, is the directory of a table of the {@code system}
     * keyspace this software does not know.
     */
    private static boolean isUnknownSystemTableDirectory(Path dir, Set<Path> dataRoots)
    {
        Path parent = dir.getParent();
        if (parent == null || !dataRoots.contains(parent.getParent()))
            return false;

        String tablePart = dir.getFileName().toString();
        String ksPart = parent.getFileName().toString();
        if (tablePart.contains("-"))
            tablePart = tablePart.split("-")[0];
        return ksPart.equals(SchemaConstants.SYSTEM_KEYSPACE_NAME)
               && !SystemKeyspace.ALL_TABLE_NAMES.contains(tablePart);
    }
}
