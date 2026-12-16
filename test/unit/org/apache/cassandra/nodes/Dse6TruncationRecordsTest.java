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

package org.apache.cassandra.nodes;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.nodes.Dse6UpgradeNodesPersistence.ImportState;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The truncation records a node in the DSE 6 mode writes into DSE's {@code nodes/local}
 * ({@link Dse6TruncationRecords}): DSE's own keys untouched, an entry keeping the later time and position, the
 * import marker still matching, the owner and permissions of the file kept, the copy at the end of the drain; and
 * what is not written: a file DSE left mid-write, a layout not expected, a failed write, a node without DSE's file.
 */
@RunWith(BMUnitRunner.class)
public class Dse6TruncationRecordsTest extends CQLTester
{
    private static final String TRUNCATED_AT_KEY = Dse6TruncationRecords.TRUNCATED_AT;
    // the record of the fixture local-after-truncate: [1790262194516, 1790256233261, 253237]
    private static final UUID TRUNCATED_BY_DSE = UUID.fromString("467ee541-b828-11f1-9f9f-754297a7ef99");

    private Path tempDir;
    private File originalMetadataDir;
    private StorageCompatibilityMode modeBefore;

    @Before
    public void setUp() throws Exception
    {
        tempDir = Files.createTempDirectory("dse6-truncation-test");
        originalMetadataDir = DatabaseDescriptor.getMetadataDirectory();
        DatabaseDescriptor.setMetadataDirectory(new File(tempDir));
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        NodesPersistence tables = new NodesPersistence();
        for (PeerInfo peer : tables.loadPeers().collect(Collectors.toList()))
            tables.deletePeer(peer.getPeerAddressAndPort());
    }

    @After
    public void tearDown()
    {
        try
        {
            Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        }
        finally
        {
            DatabaseDescriptor.setMetadataDirectory(originalMetadataDir);
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            new File(tempDir).deleteRecursive();
        }
    }

    private Path importedNodesDirectory() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        Path nodes = DseFixtures.installNodesDirectory(tempDir, DseVersion.DSE_6_9_26, false);
        Dse6UpgradeNodesPersistence persistence = new Dse6UpgradeNodesPersistence();
        persistence.loadLocal();
        persistence.loadPeers().collect(Collectors.toList());
        Dse6UpgradeNodesPersistence.awaitPendingCompletion();
        assertThat(Dse6UpgradeNodesPersistence.importState(false)).isEqualTo(ImportState.DONE);
        return nodes;
    }

    private static JsonNode tree(Path file) throws Exception
    {
        return CC4NodesFileReader.createCC4ObjectMapper().readTree(Files.readAllBytes(file));
    }

    @Test
    public void aRecordReachesDseFileAndOnlyItsMapChanges() throws Exception
    {
        Path nodes = importedNodesDirectory();
        Path local = nodes.resolve("local");
        JsonNode before = tree(local);
        UUID table = UUID.randomUUID();
        TruncationRecord record = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);

        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(table, record))).isTrue();

        JsonNode after = tree(local);
        assertThat(after.get(Dse6TruncationRecords.TRUNCATED_AT).get(table.toString()).toString())
            .isEqualTo("[1790300000123,1790300000000,42]");
        ObjectNode withoutRecords = ((ObjectNode) after.deepCopy());
        withoutRecords.set(Dse6TruncationRecords.TRUNCATED_AT, before.get(Dse6TruncationRecords.TRUNCATED_AT));
        assertThat(withoutRecords).isEqualTo(before);
        // read back as an import of DSE's file reads it, and the marker follows the new file: no new import
        assertThat(CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords()).containsEntry(table, record);
        assertThat(Dse6UpgradeNodesPersistence.importState(false)).isEqualTo(ImportState.DONE);
        assertThat(Files.exists(nodes.resolve("local.txn"))).isFalse();

        // nothing new: the file is not written again
        long modified = Files.getLastModifiedTime(local).toMillis();
        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(table, record))).isFalse();
        assertThat(Files.getLastModifiedTime(local).toMillis()).isEqualTo(modified);
    }

    /**
     * An entry keeps the later time and the later position of DSE's record and the node's: a record covered by DSE's is
     * not written; one at an earlier time but a later position (the clock stepped back) moves the position only; one
     * at a later time but an earlier position moves the time only.
     */
    @Test
    public void anEntryKeepsTheLaterTimeAndTheLaterPosition() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        Path nodes = Files.createDirectories(tempDir.resolve("nodes"));
        Path local = nodes.resolve("local");
        Files.copy(DseFixtures.nodesLocalAfterTruncate(), local, StandardCopyOption.REPLACE_EXISTING);

        TruncationRecord covered = new TruncationRecord(new CommitLogPosition(1790256233261L, 253236), 1790262194515L);
        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(TRUNCATED_BY_DSE, covered))).isFalse();
        assertThat(entry(local)).isEqualTo("[1790262194516,1790256233261,253237]");

        TruncationRecord clockBack = new TruncationRecord(new CommitLogPosition(1790256233261L, 253238),
                                                          1790262194515L);
        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(TRUNCATED_BY_DSE, clockBack))).isTrue();
        assertThat(entry(local)).isEqualTo("[1790262194516,1790256233261,253238]");

        TruncationRecord laterTime = new TruncationRecord(new CommitLogPosition(1790256233261L, 1), 1790262194600L);
        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(TRUNCATED_BY_DSE, laterTime))).isTrue();
        assertThat(entry(local)).isEqualTo("[1790262194600,1790256233261,253238]");
        assertThat(CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords())
        .containsExactly(Map.entry(TRUNCATED_BY_DSE, new TruncationRecord(new CommitLogPosition(1790256233261L, 253238),
                                                                          1790262194600L)));
        // no marker before (no import): none is written
        assertThat(Files.exists(nodes.resolve(Dse6UpgradeNodesPersistence.IMPORT_MARKER_NAME))).isFalse();
    }

    private static String entry(Path local) throws Exception
    {
        return tree(local).get(Dse6TruncationRecords.TRUNCATED_AT).get(TRUNCATED_BY_DSE.toString()).toString();
    }

    @Test
    public void saveTruncationRecordWritesDseFileInTheDse6ModeOnly() throws Exception
    {
        Path nodes = importedNodesDirectory();
        Path local = nodes.resolve("local");
        byte[] dseBytes = Files.readAllBytes(local);
        TableId outside = TableId.generate();
        TableId inside = TableId.generate();

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE,
                                                                            StorageCompatibilityMode.UPGRADING,
                                                                            StorageCompatibilityMode.DSE_5_1 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            SystemKeyspace.saveTruncationRecord(outside, 1790300000000L, new CommitLogPosition(1790300000000L, 1));
            assertThat(Files.readAllBytes(local)).as(mode.name()).isEqualTo(dseBytes);
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        CommitLogPosition position = new CommitLogPosition(1790300000001L, 7);
        SystemKeyspace.saveTruncationRecord(inside, 1790300000100L, position);
        Map<UUID, TruncationRecord> read = CC4NodesFileReader.tryReadLocalInfo().getTruncationRecords();
        assertThat(read).containsEntry(inside.asUUID(), new TruncationRecord(position, 1790300000100L));
        // every record of the node is written, also those saved outside the mode
        assertThat(read).containsKey(outside.asUUID());
        assertThat(Dse6UpgradeNodesPersistence.importState(false)).isEqualTo(ImportState.DONE);
    }

    @Test
    public void aDseWriteInterruptedLeavesTheFileToDse() throws Exception
    {
        Path nodes = importedNodesDirectory();
        Path local = nodes.resolve("local");
        Files.copy(local, nodes.resolve("local.old"));
        byte[] before = Files.readAllBytes(local);
        TruncationRecord record = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);
        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(UUID.randomUUID(), record))).isFalse();
        assertThat(Files.readAllBytes(local)).isEqualTo(before);
    }

    @Test
    public void anUnexpectedLayoutFailsTheCopyAndKeepsTheRecordOfTheTables() throws Exception
    {
        Path nodes = importedNodesDirectory();
        Path local = nodes.resolve("local");
        Files.write(local, CC4NodesFileReader.createCC4ObjectMapper().writeValueAsBytes(Map.of(TRUNCATED_AT_KEY, 7)));
        TableId table = TableId.generate();
        CommitLogPosition position = new CommitLogPosition(1790300000002L, 3);
        // the save logs the failure and keeps its record
        SystemKeyspace.saveTruncationRecord(table, 1790300000200L, position);
        assertThat(SystemKeyspace.getTruncatedPosition(table)).isEqualTo(position);
        assertThatThrownBy(Dse6TruncationRecords::mirror).isInstanceOf(IllegalStateException.class)
                                                         .hasMessageContaining("Unexpected layout of " + local);
    }

    /** The rewritten file keeps the owner, group and permissions of DSE's file, whatever the umask. */
    @Test
    public void theFileKeepsItsOwnerAndPermissions() throws Exception
    {
        Path local = importedNodesDirectory().resolve("local");
        Set<PosixFilePermission> mode = PosixFilePermissions.fromString("rw-r-----");
        Files.setPosixFilePermissions(local, mode);
        PosixFileAttributes before = Files.readAttributes(local, PosixFileAttributes.class);
        TruncationRecord record = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);

        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(UUID.randomUUID(), record))).isTrue();

        PosixFileAttributes after = Files.readAttributes(local, PosixFileAttributes.class);
        assertThat(after.permissions()).isEqualTo(mode);
        assertThat(after.owner()).isEqualTo(before.owner());
        assertThat(after.group()).isEqualTo(before.group());
    }

    /** The end of the drain copies a record the save did not copy, then shuts the executors and reports DRAINED. */
    @Test
    public void theDrainCopiesTheRecordsBeforeDrained() throws Exception
    {
        Path local = importedNodesDirectory().resolve("local");
        UUID table = UUID.randomUUID();
        TruncationRecord record = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);
        Nodes.local().update(info -> info.addTruncationRecord(table, record), true);
        assertThat(Dse6TruncationRecords.read(local)).doesNotContainKey(table);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Object modeBefore = operationMode();
        try
        {
            StorageService.instance.finishDrain(executor);
            assertThat(Dse6TruncationRecords.read(local)).containsEntry(table, record);
            assertThat(executor.isShutdown()).isTrue();
            assertThat(StorageService.instance.isDrained()).isTrue();
        }
        finally
        {
            setOperationMode(modeBefore);
            executor.shutdownNow();
        }
    }

    /** A failed copy at the drain leaves the node short of DRAINED, its executors running. */
    @Test
    public void aFailedCopyLeavesTheDrainShortOfDrained() throws Exception
    {
        Path local = importedNodesDirectory().resolve("local");
        Files.write(local, CC4NodesFileReader.createCC4ObjectMapper().writeValueAsBytes(Map.of(TRUNCATED_AT_KEY, 7)));
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Object modeBefore = operationMode();
        try
        {
            assertThatThrownBy(() -> StorageService.instance.finishDrain(executor))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Unexpected layout of " + local);
            assertThat(executor.isShutdown()).isFalse();
            assertThat(StorageService.instance.isDrained()).isFalse();
        }
        finally
        {
            setOperationMode(modeBefore);
            executor.shutdownNow();
        }
    }

    private static Object operationMode() throws Exception
    {
        Field field = StorageService.class.getDeclaredField("operationMode");
        field.setAccessible(true);
        return field.get(StorageService.instance);
    }

    private static void setOperationMode(Object mode) throws Exception
    {
        Field field = StorageService.class.getDeclaredField("operationMode");
        field.setAccessible(true);
        field.set(StorageService.instance, mode);
    }

    /** Makes the rename over {@code local} fail: a non-empty directory takes its place, the file kept aside. */
    public static void replaceByADirectory(Path local) throws Exception
    {
        Files.move(local, local.resolveSibling("local.aside"));
        Files.createDirectories(local.resolve("child"));
    }

    @Test
    @BMRule(name = "the rename of the new nodes/local fails",
            targetClass = "org.apache.cassandra.nodes.Dse6TruncationRecords",
            targetMethod = "write(java.nio.file.Path,java.nio.file.Path,com.fasterxml.jackson.databind.ObjectMapper," +
                           "com.fasterxml.jackson.databind.JsonNode)",
            targetLocation = "AT INVOKE java.nio.file.Files.move",
            action = "org.apache.cassandra.nodes.Dse6TruncationRecordsTest.replaceByADirectory($2)")
    public void aFailedWriteLeavesNoTemporaryFileAndTheRecordOfTheTables() throws Exception
    {
        Path nodes = importedNodesDirectory();
        TableId table = TableId.generate();
        CommitLogPosition position = new CommitLogPosition(1790300000003L, 4);
        // the save logs the failure and keeps its record
        SystemKeyspace.saveTruncationRecord(table, 1790300000300L, position);
        assertThat(SystemKeyspace.getTruncatedPosition(table)).isEqualTo(position);
        assertThat(Files.exists(nodes.resolve("local.txn"))).isFalse();
        assertThat(Files.isDirectory(nodes.resolve("local"))).isTrue();
    }

    /**
     * The sync of the directory fails after the rename of the new {@code nodes/local}: the write fails, and so does
     * each retry while the sync keeps failing, though the file already holds the record.
     */
    @Test
    @BMRule(name = "the sync of the nodes directory fails",
            targetClass = "org.apache.cassandra.nodes.Dse6TruncationRecords",
            targetMethod = "syncDirectory(java.nio.file.Path)",
            targetLocation = "AT ENTRY",
            action = "throw new org.apache.cassandra.io.FSWriteError(new java.io.IOException(\"fsync failed\"))")
    public void aFailedDirectorySyncFailsEveryRetry() throws Exception
    {
        Path nodes = importedNodesDirectory();
        UUID table = UUID.randomUUID();
        TruncationRecord record = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);
        Map<UUID, TruncationRecord> records = Collections.singletonMap(table, record);

        assertThatThrownBy(() -> Dse6TruncationRecords.mirror(records)).isInstanceOf(FSWriteError.class);
        assertThat(Dse6TruncationRecords.read(nodes.resolve("local"))).containsKey(table);
        assertThatThrownBy(() -> Dse6TruncationRecords.mirror(records)).isInstanceOf(FSWriteError.class);
        assertThatThrownBy(() -> Dse6TruncationRecords.write(nodes, records)).isInstanceOf(FSWriteError.class);
    }

    /** A directory that cannot be opened fails its sync, as a failed fsync does. */
    @Test
    public void aDirectoryThatCannotBeOpenedFailsItsSync() throws Exception
    {
        Path nodes = importedNodesDirectory();
        Dse6TruncationRecords.forceDirectory(nodes);
        assertThatThrownBy(() -> Dse6TruncationRecords.forceDirectory(nodes.resolve("missing")))
            .isInstanceOf(FSWriteError.class);
    }

    @Test
    public void concurrentTruncationsAllReachDseFile() throws Exception
    {
        Path nodes = importedNodesDirectory();
        List<TableId> tables = new ArrayList<>();
        for (int i = 0; i < 16; i++)
            tables.add(TableId.generate());
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try
        {
            List<Future<?>> saves = new ArrayList<>();
            for (int i = 0; i < tables.size(); i++)
            {
                TableId table = tables.get(i);
                long at = 1790300001000L + i;
                saves.add(executor.submit(() -> SystemKeyspace.saveTruncationRecord(table, at,
                                                                                    new CommitLogPosition(at, 1))));
            }
            for (Future<?> save : saves)
                save.get();
        }
        finally
        {
            executor.shutdownNow();
        }
        Map<UUID, TruncationRecord> read = Dse6TruncationRecords.read(nodes.resolve("local"));
        for (TableId table : tables)
            assertThat(read).containsKey(table.asUUID());
        assertThat(Dse6UpgradeNodesPersistence.importState(false)).isEqualTo(ImportState.DONE);
    }

    @Test
    public void aFailedImportIsReportedAndLeftForTheNextLoad() throws Exception
    {
        importedNodesDirectory();
        Field pending = Dse6UpgradeNodesPersistence.class.getDeclaredField("pendingCompletion");
        pending.setAccessible(true);
        @SuppressWarnings("unchecked")
        AtomicReference<org.apache.cassandra.utils.concurrent.Future<?>> reference =
            (AtomicReference<org.apache.cassandra.utils.concurrent.Future<?>>) pending.get(null);
        reference.set(ImmediateFuture.failure(new RuntimeException("flush failed")));
        TruncationRecord record = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);
        assertThatThrownBy(() -> Dse6TruncationRecords.mirror(Collections.singletonMap(UUID.randomUUID(), record)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("the DSE node metadata import did not complete")
        .hasRootCauseMessage("flush failed");
        // still there for the next load of the node metadata, which rethrows it
        assertThatThrownBy(Dse6UpgradeNodesPersistence::awaitPendingCompletion).hasMessage("flush failed");
    }

    @Test
    public void withoutDseFileInTheModeNothingIsWritten() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        TruncationRecord record = new TruncationRecord(new CommitLogPosition(1790300000000L, 42), 1790300000123L);
        assertThat(Dse6TruncationRecords.mirror(Collections.singletonMap(UUID.randomUUID(), record))).isFalse();
        assertThat(Files.exists(tempDir.resolve("nodes"))).isFalse();
    }
}
