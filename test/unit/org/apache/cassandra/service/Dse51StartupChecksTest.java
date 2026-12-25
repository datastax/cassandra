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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ULIDBasedSSTableId;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_DSE_VERSION;
import static org.apache.cassandra.service.DseStartupChecks.isCommitLogSegmentRefused;
import static org.apache.cassandra.service.DseStartupChecks.isSSTableRefused;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_5_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The startup checks with {@code storage_compatibility_mode: DSE_5_1}: what a start in the mode refuses to find on
 * disk, the upgrade marker it writes, and the refusal of a start without a DSE mode while the marker exists. Every test
 * works in data, commit log and metadata directories of its own.
 */
public class Dse51StartupChecksTest
{
    private static final StartupChecksOptions OPTIONS = new StartupChecksOptions();
    private static final String REFUSAL = "cannot enter storage_compatibility_mode DSE_5_1: the node already ran " +
                                          "without it; DSE 5.1 could not read these files after a rollback: ";

    private File[] dataDirectoriesBefore;
    private File commitLogBefore;
    private File metadataBefore;
    private StorageCompatibilityMode storageModeBefore;

    private Path root;
    private Path sstableDir;
    private Path commitLogDir;

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setUp() throws IOException
    {
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        dataDirectoriesBefore = DatabaseDescriptor.getAllDataFileLocations();
        commitLogBefore = DatabaseDescriptor.getCommitLogLocation();
        metadataBefore = DatabaseDescriptor.getMetadataDirectory();

        root = Files.createTempDirectory("dse51checks");
        Path dataDir = Files.createDirectories(root.resolve("data"));
        sstableDir = Files.createDirectories(dataDir.resolve("ks").resolve("t-269b3740b8d411f1acb39d12a1a4d70a"));
        commitLogDir = Files.createDirectories(root.resolve("commitlog"));
        DatabaseDescriptor.setDataDirectories(new File[]{ new File(dataDir) });
        DatabaseDescriptor.setCommitLogLocation(new File(commitLogDir));
        DatabaseDescriptor.setMetadataDirectory(new File(Files.createDirectories(root.resolve("metadata"))));
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_5_1);
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        DatabaseDescriptor.setDataDirectories(dataDirectoriesBefore);
        DatabaseDescriptor.setCommitLogLocation(commitLogBefore);
        DatabaseDescriptor.setMetadataDirectory(metadataBefore);
        new File(root).deleteRecursive();
    }

    private static void touch(Path dir, String... names) throws IOException
    {
        for (String name : names)
            Files.write(dir.resolve(name), new byte[0]);
    }

    /** The artefact check and its post-action, run as {@link StartupChecks#verify} does. */
    private static final Check VERIFY_ARTEFACTS =
        () -> new StartupChecks().withTest(DseStartupChecks.checkDseArtefacts).verify(OPTIONS);

    /** Runs {@link #VERIFY_ARTEFACTS}; returns its INFO lines. */
    private static List<String> verifyArtefacts() throws StartupException
    {
        return logLines(Level.INFO, VERIFY_ARTEFACTS);
    }

    /** A start-up step that can refuse the start. */
    private interface Check
    {
        void run() throws StartupException;
    }

    /** Runs {@code check}; returns the lines {@link DseStartupChecks} logged at {@code level}. */
    private static List<String> logLines(Level level, Check check) throws StartupException
    {
        Logger logger = (Logger) LoggerFactory.getLogger(DseStartupChecks.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            check.run();
        }
        finally
        {
            logger.detachAppender(appender);
        }
        List<String> lines = new ArrayList<>();
        for (ILoggingEvent event : appender.list)
        {
            if (event.getLevel() == level)
                lines.add(event.getFormattedMessage());
        }
        return lines;
    }

    @Test
    public void dse51AcceptsWhatItWritesAndWritesTheMarker() throws Exception
    {
        // big me as DSE 5.1 wrote it, nb as the node writes it, oa as tools write it; segments of DSE 5.1 and the node
        touch(sstableDir, "me-1-big-Data.db", "me-1-big-TOC.txt", "mc-2-big-Data.db", "nb-4-big-Data.db",
              "oa-5-big-Data.db");
        touch(commitLogDir, "CommitLog-6-1.log", "CommitLog-7-2.log");

        assertThat(verifyArtefacts()).containsExactly("Wrote the DSE 5.1 upgrade marker " + DseUpgradeMarker.path());
        assertThat(CassandraAuthorizer.resourceIndexFillOwed()).exists();
        String content = Files.readString(DseUpgradeMarker.path());
        assertThat(content).startsWith("DSE 5.1 in-place upgrade in progress on this node since ")
                           .endsWith("). Delete this file only after every node of the cluster runs this software, " +
                                     "before restarting with storage_compatibility_mode: UPGRADING.\n");

        // idempotent: a second start keeps the marker as it is, and says nothing about it
        assertThat(verifyArtefacts()).isEmpty();
        assertThat(Files.readString(DseUpgradeMarker.path())).isEqualTo(content);
    }

    @Test
    public void dse51RefusesWhatItDoesNotWrite() throws Exception
    {
        String ulid = ULIDBasedSSTableId.Builder.instance.generator(Stream.empty()).get().toString();
        touch(sstableDir, "me-1-big-Data.db", "nb-2-big-Data.db", "pa-3-big-Data.db", "aa-4-bti-Data.db",
              "bb-5-bti-Data.db", "me-6-xyz-Data.db", "me-" + ulid + "-big-Data.db");
        touch(commitLogDir, "CommitLog-6-1.log", "CommitLog-7-2.log", "CommitLog-8-3.log", "CommitLog-680-5.log");
        assertThatThrownBy(() -> DseStartupChecks.checkDseArtefacts.execute(OPTIONS))
        .isInstanceOf(StartupException.class)
        .hasMessageStartingWith(REFUSAL)
        .hasMessageContaining("pa-3-big-Data.db")
        .hasMessageContaining("aa-4-bti-Data.db")
        .hasMessageContaining("bb-5-bti-Data.db")
        .hasMessageContaining("me-6-xyz-Data.db")
        .hasMessageContaining("me-" + ulid + "-big-Data.db")
        .hasMessageContaining("CommitLog-8-3.log")
        .hasMessageContaining("CommitLog-680-5.log")
        .hasMessageNotContaining("me-1-big-Data.db")
        .hasMessageNotContaining("nb-2-big-Data.db")
        .hasMessageNotContaining("CommitLog-6-1.log")
        .hasMessageNotContaining("CommitLog-7-2.log")
        .hasMessageEndingWith(". Restore the node from its pre-upgrade snapshot")
        .satisfies(e -> assertThat(((StartupException) e).returnCode).isEqualTo(StartupException.ERR_WRONG_DISK_STATE));
        assertThat(DseUpgradeMarker.exists()).isFalse();
        assertThat(CassandraAuthorizer.resourceIndexFillOwed()).doesNotExist();
    }

    /** Only the DSE 5.1 mode owes the reverse index of system_auth a fill: DSE 6 keeps DSE's own index or none. */
    @Test
    public void theDse6ModeOwesNoIndexFill() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
        DseStartupChecks.checkDseArtefacts.execute(OPTIONS);
        assertThat(CassandraAuthorizer.resourceIndexFillOwed()).doesNotExist();
    }

    @Test
    public void theRulesOfEachModeDiffer()
    {
        assertThat(isSSTableRefused("nb-1-big-Data.db", DSE_5_1)).isFalse();
        assertThat(isSSTableRefused("nb-1-big-Data.db", DSE_6_8)).isTrue();
        assertThat(isSSTableRefused("bb-1-bti-Data.db", DSE_5_1)).isTrue();
        assertThat(isSSTableRefused("bb-1-bti-Data.db", DSE_6_8)).isFalse();
        assertThat(isSSTableRefused("oa-1-big-Data.db", DSE_5_1)).isFalse();
        assertThat(isSSTableRefused("pa-1-big-Data.db", DSE_5_1)).isTrue();
        // names that do not parse are left to the other checks
        assertThat(isSSTableRefused("ks-t-ka-1-Data.db", DSE_5_1)).isFalse();
        assertThat(isSSTableRefused("me-not!an!id-big-Data.db", DSE_5_1)).isFalse();
        // DSE 6's 680 is refused in DSE_5_1 only
        assertThat(isCommitLogSegmentRefused("CommitLog-680-1.log", DSE_5_1)).isTrue();
        assertThat(isCommitLogSegmentRefused("CommitLog-680-1.log", DSE_6_8)).isFalse();
        assertThat(isCommitLogSegmentRefused("CommitLog-6-1.log", DSE_5_1)).isFalse();
        assertThat(isCommitLogSegmentRefused("CommitLog-1234567890123.log", DSE_5_1)).isFalse();
    }

    /** No name of a file DSE 5.1.51 wrote is refused; the same names as trie sstables or DSE 6 segments are. */
    @Test
    public void theFilesDse51WroteAreNotFlagged() throws IOException
    {
        List<String> sstables;
        List<String> segments;
        try (Stream<Path> files = Files.walk(DseFixtures.ROOT))
        {
            List<String> names = files.filter(Files::isRegularFile)
                                      .filter(Dse51Fixtures::isDse51Fixture)
                                      .map(p -> p.getFileName().toString()).collect(Collectors.toList());
            sstables = names.stream().filter(n -> Descriptor.isValidFile(new File(n))).collect(Collectors.toList());
            // the fixtures keep the segments compressed
            segments = names.stream().filter(n -> n.startsWith("CommitLog-")).map(n -> n.replaceFirst("\\.gz$", ""))
                            .collect(Collectors.toList());
        }
        assertThat(sstables).isNotEmpty().allMatch(n -> n.startsWith(Dse51Fixtures.SSTABLE_VERSION + '-'));
        assertThat(segments).isNotEmpty();
        assertThat(sstables).noneMatch(n -> isSSTableRefused(n, DSE_5_1));
        assertThat(segments).noneMatch(n -> isCommitLogSegmentRefused(n, DSE_5_1));
        assertThat(sstables).allMatch(n -> isSSTableRefused(n.replace("-big-", "-bti-"), DSE_5_1));
        assertThat(segments).allMatch(n -> isCommitLogSegmentRefused(
            n.replaceFirst("^CommitLog-" + Dse51Fixtures.COMMIT_LOG_VERSION + '-', "CommitLog-680-"), DSE_5_1));
    }

    /**
     * The marker of a DSE 6 upgrade refuses a start in DSE_5_1, whose dialect DSE 6 nodes do not speak, and the marker
     * of a DSE 5.1 upgrade a start in DSE_6_8; each mode starts with its own marker.
     */
    @Test
    public void theMarkerOfTheOtherReleaseRefusesTheStart() throws Exception
    {
        String refusal = "The DSE upgrade marker " + DseUpgradeMarker.path() + " is not of %s: set the " +
                         "storage_compatibility_mode of the release it names";
        assertThat(DseUpgradeMarker.writeIfAbsent("DSE 6")).isTrue();
        assertThatThrownBy(() -> DseStartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS))
        .isInstanceOf(StartupException.class)
        .hasMessage(String.format(refusal, "DSE 5.1"));
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        DseStartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS);

        Files.delete(DseUpgradeMarker.path());
        assertThat(DseUpgradeMarker.writeIfAbsent("DSE 5.1")).isTrue();
        assertThatThrownBy(() -> DseStartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS))
        .isInstanceOf(StartupException.class)
        .hasMessage(String.format(refusal, "DSE 6"));
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        DseStartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS);

        // an empty or hand-written marker names no release: no mode is refused
        for (String content : new String[]{ "", "upgrade\n" })
        {
            Files.writeString(DseUpgradeMarker.path(), content);
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_5_1,
                                                                                 StorageCompatibilityMode.DSE_6_8 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                DseStartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS);
            }
        }
    }

    /**
     * In a DSE mode a marker that cannot be read (here a directory) does not refuse the start and gets a WARN naming
     * it; a missing marker gets none.
     */
    @Test
    public void aMarkerThatCannotBeReadIsLoggedInTheDseModes() throws Exception
    {
        assertThat(markerWarnings()).isEmpty();
        Files.createDirectories(DseUpgradeMarker.path());
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_5_1,
                                                                             StorageCompatibilityMode.DSE_6_8 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThat(markerWarnings()).as("%s", mode)
                                        .singleElement()
                                        .asString()
                                        .startsWith("Unable to read the DSE upgrade marker " + DseUpgradeMarker.path())
                                        .endsWith(": the release it names is not checked");
        }
    }

    /** Runs {@link DseStartupChecks#checkDsePeersWithoutFlag}; returns its WARN lines. */
    private static List<String> markerWarnings() throws StartupException
    {
        return logLines(Level.WARN, () -> DseStartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS));
    }

    /**
     * The metadata directory is a file: the file owing the fill of the reverse index cannot be written, which refuses
     * the start, so that the grants of DSE 5.1 are never left out of the index; the marker is not written either.
     */
    @Test
    public void anUnwritableMetadataDirectoryRefusesTheStart() throws Exception
    {
        Path notADirectory = Files.createFile(root.resolve("not-a-directory"));
        DatabaseDescriptor.setMetadataDirectory(new File(notADirectory));
        assertThatThrownBy(VERIFY_ARTEFACTS::run)
        .isInstanceOf(StartupException.class)
        .hasMessage("Unable to write " + CassandraAuthorizer.resourceIndexFillOwed() + ", which makes the node fill " +
                    "resource_role_permissons_index with the grants of DSE 5.1")
        .satisfies(e -> assertThat(((StartupException) e).returnCode).isEqualTo(StartupException.ERR_WRONG_DISK_STATE));
        assertThat(Files.exists(DseUpgradeMarker.path())).isFalse();
    }

    /**
     * A metadata directory configured as a symlink to a directory gets the fill record and the marker: up to JDK 12,
     * {@code Files.createDirectories} throws on such a symlink, so the test fails without the fix only on JDK 11.
     */
    @Test
    public void aMetadataDirectoryConfiguredAsASymlinkGetsTheMarker() throws Exception
    {
        Path metadata = Files.createDirectories(root.resolve("metadata-disk"));
        DatabaseDescriptor.setMetadataDirectory(new File(Files.createSymbolicLink(root.resolve("metadata-link"),
                                                                                  metadata)));
        assertThat(verifyArtefacts()).containsExactly("Wrote the DSE 5.1 upgrade marker " + DseUpgradeMarker.path());
        assertThat(metadata.resolve(CassandraAuthorizer.resourceIndexFillOwed().getFileName())).exists();
        assertThat(metadata.resolve(DseUpgradeMarker.FILE_NAME)).exists();
    }

    @Test
    public void dse51InspectsDirectoriesConfiguredAsSymlinks() throws Exception
    {
        // a data directory in a directory named system and linked to a directory named backups, a keyspace directory
        // and table directories linked to another disk, under other names: system tables are known or not by their
        // configured names
        Path systemParent = Files.createDirectories(root.resolve(SchemaConstants.SYSTEM_KEYSPACE_NAME));
        Path dataLink = Files.createSymbolicLink(systemParent.resolve("data-link"),
                                                 Files.createDirectories(root.resolve("disk2").resolve("backups")));
        Path linkedTable = Files.createDirectories(dataLink.resolve("ks")
                                                           .resolve("u-369b3740b8d411f1acb39d12a1a4d70a"));
        String tableName = "v-469b3740b8d411f1acb39d12a1a4d70a";
        Path tableLink = Files.createSymbolicLink(sstableDir.resolveSibling(tableName),
                                                  Files.createDirectories(root.resolve("disk3").resolve(tableName)));
        Path systemDir = Files.createDirectories(root.resolve("data").resolve(SchemaConstants.SYSTEM_KEYSPACE_NAME));
        Path localTarget = root.resolve("disk4").resolve(SchemaConstants.SYSTEM_KEYSPACE_NAME).resolve("local_storage");
        Path localLink = Files.createSymbolicLink(systemDir.resolve(SystemKeyspace.LOCAL +
                                                                    "-7ad54392bcdd35a684174e047860b377"),
                                                  Files.createDirectories(localTarget));
        Path unknownLink = Files.createSymbolicLink(systemDir.resolve("dse_only-569b3740b8d411f1acb39d12a1a4d70a"),
                                                    Files.createDirectories(root.resolve("disk5").resolve("dse_only")));
        Path keyspaceLink = Files.createSymbolicLink(root.resolve("data").resolve("ks2"),
                                                     Files.createDirectories(root.resolve("disk6").resolve("other")));
        Path inLinkedKeyspace = Files.createDirectories(keyspaceLink.resolve("w-669b3740b8d411f1acb39d12a1a4d70a"));
        DatabaseDescriptor.setDataDirectories(new File[]{ new File(root.resolve("data")), new File(dataLink) });
        touch(linkedTable, "pa-1-big-Data.db");
        touch(tableLink, "bb-2-bti-Data.db");
        touch(localLink, "pa-3-big-Data.db");
        touch(unknownLink, "pa-4-big-Data.db");
        touch(inLinkedKeyspace, "pa-5-big-Data.db");
        assertThatThrownBy(() -> DseStartupChecks.checkDseArtefacts.execute(OPTIONS))
        .isInstanceOf(StartupException.class)
        .hasMessageStartingWith(REFUSAL)
        .hasMessageContaining(linkedTable.resolve("pa-1-big-Data.db").toString())
        .hasMessageContaining(tableLink.resolve("bb-2-bti-Data.db").toString())
        .hasMessageContaining(localLink.resolve("pa-3-big-Data.db").toString())
        .hasMessageContaining(inLinkedKeyspace.resolve("pa-5-big-Data.db").toString())
        .hasMessageNotContaining("pa-4-big-Data.db");
    }

    /** A symlink back to a parent directory is skipped with a warning; the rest of the walk goes on. */
    @Test
    public void aSymlinkCycleInADataDirectoryIsSkipped() throws Exception
    {
        Path loop = Files.createSymbolicLink(sstableDir.resolve("loop"), root.resolve("data"));
        try
        {
            touch(sstableDir, "pa-1-big-Data.db");
            Logger logger = (Logger) LoggerFactory.getLogger(DseStartupChecks.class);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            logger.addAppender(appender);
            try
            {
                assertThatThrownBy(() -> DseStartupChecks.checkDseArtefacts.execute(OPTIONS))
                .isInstanceOf(StartupException.class)
                .hasMessageStartingWith(REFUSAL)
                .hasMessageContaining(sstableDir.resolve("pa-1-big-Data.db").toString());
            }
            finally
            {
                logger.detachAppender(appender);
            }
            assertThat(appender.list).filteredOn(e -> e.getLevel() == Level.WARN)
                                     .extracting(ILoggingEvent::getFormattedMessage)
                                     .containsExactly("Not inspecting " + loop + " for DSE sstables: it is a " +
                                                      "symlink cycle");
        }
        finally
        {
            // the tree is deleted following symlinks
            Files.delete(loop);
        }
    }

    @Test
    public void upgradingIsRefusedWhileTheMarkerExists() throws Exception
    {
        assertThat(verifyArtefacts()).hasSize(1);
        DseStartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        assertThatThrownBy(() -> DseStartupChecks.checkDsePeersWithoutFlag.execute(OPTIONS))
        .isInstanceOf(StartupException.class)
        .hasMessageStartingWith("storage_compatibility_mode is UPGRADING but the DSE upgrade marker " +
                                DseUpgradeMarker.path() + " exists: ");
    }

    /** DSE_5_1 gossips the DSE version 5.1.51: the property that sets it in the DSE 6 modes refuses the start. */
    @Test
    public void theDseVersionPropertyRefusesTheStart() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_5_1);
        assertThat(new StartupChecks().withDefaultTests().getPreFlightChecks())
        .contains(DseStartupChecks.checkGossipedDseVersion);
        try (WithProperties unset = new WithProperties().clear(STORAGE_COMPATIBILITY_MODE_DSE_VERSION))
        {
            DseStartupChecks.checkGossipedDseVersion.execute(OPTIONS);
        }
        try (WithProperties set = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_DSE_VERSION, "5.1.51"))
        {
            assertThatThrownBy(() -> DseStartupChecks.checkGossipedDseVersion.execute(OPTIONS))
            .isInstanceOf(StartupException.class)
            .hasMessage("storage_compatibility_mode DSE_5_1 gossips the DSE version 5.1.51: remove " +
                        STORAGE_COMPATIBILITY_MODE_DSE_VERSION.getKey());
        }
    }
}
