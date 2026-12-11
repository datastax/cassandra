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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.util.File;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rule of the rollback check on the commit log ({@link Dse51RollbackInspection#countEntries}), on segments this
 * software writes: an entry per mutation but for those of the tables a refused start writes, and none once the tables
 * are flushed, the segments recycled and the commit log shut down, the steps of a drain, here in the storage mode
 * {@code NONE}. Neither the inspection nor the {@code DSE_5_1} startup checks refuse {@code commitlog_compression},
 * so the drain runs without compression and with it.
 */
public class Dse51RollbackCommitLogTest extends CQLTester
{
    /** The entries of every segment of the commit log directory, and the errors of their reads. */
    private static int entries(List<String> errors)
    {
        return entries(errors, new HashSet<>());
    }

    /**
     * As {@link #entries(List)}; the compressor of each segment that holds entries is added to {@code compressors}
     * ({@code none} without one).
     */
    private static int entries(List<String> errors, Set<String> compressors)
    {
        int entries = 0;
        File[] segments = DatabaseDescriptor.getCommitLogLocation().tryList(f -> CommitLogDescriptor.isValid(f.name()));
        assertThat(segments).isNotNull();
        for (File segment : segments)
        {
            int segmentEntries = Dse51RollbackInspection.countEntries(segment, errors);
            if (segmentEntries == 0)
                continue;
            entries += segmentEntries;
            ParameterizedClass compression = CommitLogDescriptor.fromHeader(segment,
                                                                            DatabaseDescriptor.getEncryptionContext())
                                                                .compression;
            compressors.add(compression == null ? "none" : compression.class_name);
        }
        return entries;
    }

    /**
     * The writes of a start refused after the migration of system (system.local, the tables the migration fills) are
     * not counted; those of system.paxos, system.batches, of a table of another keyspace, and a mutation of a replaced
     * table with another one are.
     */
    @Test
    public void theWritesOfARefusedStartAreNotCounted() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        CommitLog.instance.sync(true);
        List<String> errors = new ArrayList<>();
        int before = entries(errors);

        SystemKeyspace.persistLocalMetadata();
        QueryProcessor.executeInternal("INSERT INTO system.peers_v2 (peer, peer_port, data_center) " +
                                       "VALUES ('127.0.0.99', 7000, 'dc1')");
        QueryProcessor.executeInternal("INSERT INTO system.peers (peer, data_center) VALUES ('127.0.0.99', 'dc1')");
        QueryProcessor.executeInternal("INSERT INTO system.compaction_history (id, keyspace_name) " +
                                       "VALUES (now(), 'ks')");
        CommitLog.instance.sync(true);
        assertThat(entries(errors)).as("after the writes of a start").isEqualTo(before);

        QueryProcessor.executeInternal("INSERT INTO system.paxos (row_key, cf_id, in_progress_ballot) " +
                                       "VALUES (0x01, uuid(), now())");
        QueryProcessor.executeInternal("INSERT INTO system.batches (id, mutations, version) VALUES (now(), [], 12)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        QueryProcessor.executeInternal("BEGIN UNLOGGED BATCH " +
                                       "INSERT INTO system.available_ranges_v2 (keyspace_name) VALUES ('ks'); " +
                                       "INSERT INTO system.built_views (keyspace_name, view_name) " +
                                       "VALUES ('ks', 'v'); " +
                                       "APPLY BATCH");
        CommitLog.instance.sync(true);
        assertThat(entries(errors)).as("after a Paxos, a batchlog, a table and a two-table write")
                                   .isEqualTo(before + 4);
        assertThat(errors).isEmpty();
    }

    @Test
    public void aDrainLeavesNoMutationInTheCommitLog() throws Throwable
    {
        aDrainLeavesNoMutation(null);
    }

    @Test
    public void aDrainLeavesNoMutationInACompressedCommitLog() throws Throwable
    {
        aDrainLeavesNoMutation(new ParameterizedClass(LZ4Compressor.class.getName(), Map.of()));
    }

    /** The drain, with the commit log written with {@code compression}; the configured one is restored after it. */
    private void aDrainLeavesNoMutation(@Nullable ParameterizedClass compression) throws Throwable
    {
        ParameterizedClass configured = DatabaseDescriptor.getCommitLogCompression();
        restartCommitLog(compression);
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
            CompactionManager.instance.disableAutoCompaction();
            for (int i = 0; i < 10; i++)
                execute("INSERT INTO %s (k, v) VALUES (?, ?)", i, i);
            CommitLog.instance.sync(true);
            List<String> errors = new ArrayList<>();
            Set<String> compressors = new HashSet<>();
            assertThat(entries(errors, compressors)).as("the entries before the drain").isGreaterThanOrEqualTo(10);
            assertThat(errors).isEmpty();
            assertThat(compressors).containsExactly(compression == null ? "none" : compression.class_name);

            // what the drain does to the commit log: every table flushed, the segments recycled, the commit log shut
            // down
            for (ColumnFamilyStore cfs : ColumnFamilyStore.all())
                cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            CommitLog.instance.forceRecycleAllSegments();
            CommitLog.instance.shutdownBlocking();
            try
            {
                assertThat(entries(errors, compressors)).as("the entries after the drain").isZero();
                assertThat(errors).isEmpty();
            }
            finally
            {
                CommitLog.instance.restartUnsafe();
            }
        }
        finally
        {
            restartCommitLog(configured);
        }
    }

    /** Restarts the commit log, its segments deleted, to write new ones with {@code compression}. */
    private static void restartCommitLog(@Nullable ParameterizedClass compression) throws IOException
    {
        DatabaseDescriptor.setCommitLogCompression(compression);
        // the disk access mode depends on the compression; a stale one leaves the restarted commit log without segments
        DatabaseDescriptor.initializeCommitLogDiskAccessMode();
        CommitLog.instance.resetUnsafe(true);
    }
}
