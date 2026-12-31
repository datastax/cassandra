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

package org.apache.cassandra.db.commitlog;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * In the DSE 6 mode the commit log segments are of version 6, their mutations at messaging version 11, as DSE 6
 * replays after a rollback; every other mode keeps the version of its storage messaging version.
 */
public class Dse6CommitLogVersionTest extends CQLTester
{
    private StorageCompatibilityMode modeBefore;

    @Before
    public void rememberMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        CommitLog.instance.resetUnsafe(true);
    }

    /** The messaging version of the mutations and the commit log version per mode, as literals. */
    @Test
    public void versionsPerMode()
    {
        Map<StorageCompatibilityMode, List<Integer>> expected = new EnumMap<>(StorageCompatibilityMode.class);
        expected.put(StorageCompatibilityMode.CASSANDRA_4, List.of(12, 7));
        expected.put(StorageCompatibilityMode.HCD_1, List.of(12, 7));
        expected.put(StorageCompatibilityMode.DSE_6_8, List.of(11, 6));
        expected.put(StorageCompatibilityMode.DSE_6_9, List.of(11, 6));
        expected.put(StorageCompatibilityMode.DSE_5_1, List.of(12, 7));
        expected.put(StorageCompatibilityMode.UPGRADING, List.of(110, 110));
        expected.put(StorageCompatibilityMode.NONE, List.of(110, 110));
        assertThat(expected).hasSize(StorageCompatibilityMode.values().length);
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThat(List.of(mode.commitLogMessagingVersion(), CommitLogDescriptor.currentStorageVersion()))
                .as(mode.name())
                .isEqualTo(expected.get(mode));
        }
    }

    @Test
    public void segmentsWrittenInTheModeAreOfVersion6AndReplay() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        CommitLog.instance.resetUnsafe(true);
        for (int k = 0; k < 5; k++)
            execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", k, k, "v" + k);
        execute("DELETE FROM %s WHERE k = 3");
        CommitLog.instance.sync(true);

        List<File> segments = CommitLogReaderTest.getCommitLogs();
        assertThat(segments).isNotEmpty()
                            .allSatisfy(segment -> assertThat(segment.name()).startsWith("CommitLog-6-"));
        TableMetadata table = currentTableMetadata();
        CommitLogReaderTest.TestCLRHandler handler = new CommitLogReaderTest.TestCLRHandler(table);
        CommitLogReader reader = new CommitLogReader();
        for (File segment : segments)
            reader.readCommitLogSegment(handler, segment, CommitLogReader.ALL_MUTATIONS, false);
        List<Integer> keys = new ArrayList<>();
        for (Mutation mutation : handler.seenMutations)
            keys.add(Int32Type.instance.compose(mutation.getPartitionUpdate(table).partitionKey().getKey()));
        assertThat(keys).containsExactly(0, 1, 2, 3, 4, 3);
        PartitionUpdate deletion = handler.seenMutations.get(5).getPartitionUpdate(table);
        assertThat(deletion.partitionLevelDeletion().isLive()).isFalse();

        // outside the mode: version 7 again
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        CommitLog.instance.resetUnsafe(true);
        execute("INSERT INTO %s (k, c, v) VALUES (0, 0, 'v')");
        CommitLog.instance.sync(true);
        assertThat(CommitLogReaderTest.getCommitLogs())
            .allSatisfy(segment -> assertThat(segment.name()).startsWith("CommitLog-7-"));
    }

    /** The segments of the DSE 6 mode are read after the switch to {@code UPGRADING} and to {@code NONE}. */
    @Test
    public void segmentsOfTheModeAreReadAfterTheSwitch() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        CommitLog.instance.resetUnsafe(true);
        for (int k = 0; k < 3; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, "v" + k);
        CommitLog.instance.sync(true);
        List<File> segments = CommitLogReaderTest.getCommitLogs();
        assertThat(segments).allSatisfy(segment -> assertThat(segment.name()).startsWith("CommitLog-6-"));

        TableMetadata table = currentTableMetadata();
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.UPGRADING,
                                                                            StorageCompatibilityMode.NONE })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            CommitLogReaderTest.TestCLRHandler handler = new CommitLogReaderTest.TestCLRHandler(table);
            CommitLogReader reader = new CommitLogReader();
            for (File segment : segments)
                reader.readCommitLogSegment(handler, segment, CommitLogReader.ALL_MUTATIONS, false);
            List<Integer> keys = new ArrayList<>();
            for (Mutation mutation : handler.seenMutations)
                keys.add(Int32Type.instance.compose(mutation.getPartitionUpdate(table).partitionKey().getKey()));
            assertThat(keys).as(mode.name()).containsExactly(0, 1, 2);
        }
    }

    /**
     * A local deletion time past 2038 cannot be written at messaging version 11: in the DSE 6 mode the write fails in
     * the commit log, and no memtable takes it.
     */
    @Test
    public void aDeletionTimePast2038FailsTheWriteInTheMode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        TableMetadata table = currentTableMetadata();
        Mutation past2038 = RowUpdateBuilder.deleteRowAt(table, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L, 1);
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                            StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            CommitLog.instance.resetUnsafe(true);
            // the write fails before it takes a segment, so nothing else waits for one
            CommitLog.instance.getSegmentManager().awaitManagementTasksCompletion();
            assertThatThrownBy(() -> past2038.apply())
            .as(mode.name())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("is past 2038 and cannot be serialized at messaging version " +
                                  MessagingService.VERSION_3014);
            assertThat(execute("SELECT * FROM %s")).as(mode.name()).isEmpty();
            CommitLog.instance.sync(true);
            CommitLogReaderTest.TestCLRHandler handler = new CommitLogReaderTest.TestCLRHandler(table);
            for (File segment : CommitLogReaderTest.getCommitLogs())
                new CommitLogReader().readCommitLogSegment(handler, segment, CommitLogReader.ALL_MUTATIONS, false);
            assertThat(handler.seenMutations).as(mode.name()).isEmpty();
        }
        // outside the mode the same write is taken
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        CommitLog.instance.resetUnsafe(true);
        past2038.apply();
    }
}
