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

package org.apache.cassandra.distributed.test.dsecompat;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IIsolatedExecutor.SerializableCallable;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.DseStartupChecks;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The end of an in-place upgrade from DSE: the nodes leave the DSE mode for {@code storage_compatibility_mode:
 * UPGRADING} one at a time, then switch to {@code NONE} one at a time. At every step each node coordinates writes and
 * reads at ALL and lightweight transactions, and each restarted node reads from its own files a row flushed in the
 * DSE mode (from a file written in the DSE mode at the restarts in UPGRADING; by the restarts in NONE a compaction
 * in UPGRADING may have rewritten it), and the rows of {@code compaction_history} and {@code peer_events} it wrote in
 * the DSE mode, whose tables compact. Once every node runs UPGRADING, a table created through one node reaches the
 * others. Right after the first node starts outside the mode, the startup check of the DSE mode refuses its files:
 * the node cannot enter the mode again. The restarts do not drain, as after a crash (the harness cannot stop an
 * instance after a drain).
 */
public abstract class DseModeToUpgradingTestBase extends TestBaseImpl
{
    static final int NODES = 3;
    private static final long SCHEMA_AGREEMENT_SECONDS = 60;
    /** The key of the row written and flushed while every node runs the DSE mode. */
    private static final int FLUSHED_IN_THE_MODE = 0;

    /** The tables {@link #rollToUpgradingThenNone} writes to, created before the nodes enter the mode. */
    static void createTables(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.lwt (k int PRIMARY KEY, v int)"));
    }

    /**
     * Rolls the nodes of {@code cluster}, all in {@code dseMode}, to UPGRADING (each stopped, its files of the upgrade
     * named by {@code upgradeFiles} deleted, started in UPGRADING), then to NONE. Once node 1 runs UPGRADING, before
     * the other nodes move, the startup check of {@code dseMode} refuses the files of node 1: a commit log segment of
     * version 110 and, unless null, a {@code system.local} data file matching {@code systemLocalData}.
     */
    static void rollToUpgradingThenNone(Cluster cluster, SerializableCallable<List<String>> upgradeFiles,
                                        String dseMode, String systemLocalData)
    throws Exception
    {
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL,
                                       FLUSHED_IN_THE_MODE, FLUSHED_IN_THE_MODE);
        for (IInvokableInstance instance : cluster)
        {
            instance.flush(KEYSPACE);
            // rows of compaction_history and peer_events written with the mode's definitions of the tables
            instance.nodetoolResult("compact", KEYSPACE, "t").asserts().success();
            instance.runOnInstance(() -> SystemKeyspace.updateHintsDropped(FBUtilities.getBroadcastAddressAndPort(),
                                                                           TimeUUID.Generator.nextTimeUUID(), 1));
            instance.flush(SchemaConstants.SYSTEM_KEYSPACE_NAME);
        }
        // check() increments the key before each write: its keys come after the flushed row's
        int[] key = { FLUSHED_IN_THE_MODE };
        check(cluster, key);
        for (int node = 1; node <= NODES; node++)
        {
            IInvokableInstance instance = cluster.get(node);
            List<String> files = instance.callOnInstance(upgradeFiles);
            instance.shutdown().get();
            for (String file : files)
                Files.deleteIfExists(Paths.get(file));
            restartStopped(instance, "UPGRADING");
            assertFlushedRowRead(instance);
            assertSystemTablesOfTheModeRead(instance);
            if (node == 1)
                assertReturnToTheModeRefused(instance, dseMode, systemLocalData);
            check(cluster, key);
        }
        createTableThrough(cluster, 1);
        for (int node = 1; node <= NODES; node++)
        {
            restart(cluster.get(node), "NONE");
            assertFlushedRowRead(cluster.get(node));
            assertSystemTablesOfTheModeRead(cluster.get(node));
            check(cluster, key);
        }
    }

    static void restart(IInvokableInstance instance, String mode) throws Exception
    {
        String marker = instance.callOnInstance(() -> DseUpgradeMarker.path().toString());
        instance.shutdown().get();
        // the procedure deletes the upgrade marker before a start outside the DSE modes
        if (!mode.startsWith("DSE_"))
            Files.deleteIfExists(Paths.get(marker));
        restartStopped(instance, mode);
    }

    private static void restartStopped(IInvokableInstance instance, String mode)
    {
        // a node in the DSE 6 mode sets the trie version for the whole JVM; a start outside the mode has the default
        if (!mode.startsWith("DSE_"))
            TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
        instance.config().set("storage_compatibility_mode", mode);
        instance.startup();
        assertThat(instance.callOnInstance(() -> DatabaseDescriptor.getStorageCompatibilityMode().name()))
        .isEqualTo(mode);
        assertThat(instance.nodetoolResult("compatstatus").getStdout())
        .contains("Storage compatibility mode   : " + mode + '\n');
    }

    /**
     * Once the node has run outside the mode, the startup check of the mode {@code storage} refuses its files: run here
     * on the running node, with the modes set for the check only, as a refused start would end the JVM of the test.
     */
    private static void assertReturnToTheModeRefused(IInvokableInstance instance, String storage,
                                                     String systemLocalData)
    {
        String refusal = instance.callOnInstance(() -> {
            StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.valueOf(storage));
            try
            {
                DseStartupChecks.checkDseArtefacts.execute(new StartupChecksOptions());
                return null;
            }
            catch (StartupException e)
            {
                return e.getMessage();
            }
            finally
            {
                DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            }
        });
        assertThat(refusal).startsWith("cannot enter storage_compatibility_mode " + storage + ": the node already " +
                                       "ran without it")
                           .contains("/CommitLog-110-");
        if (systemLocalData != null)
            assertThat(refusal).containsPattern("/system/local-[0-9a-f]+/" + systemLocalData);
    }

    /** Reads the row flushed in the DSE mode on {@code instance} alone, which no read at ALL has repaired. */
    private static void assertFlushedRowRead(IInvokableInstance instance)
    {
        assertThat(instance.executeInternal(withKeyspace("SELECT v FROM %s.t WHERE k = ?"), FLUSHED_IN_THE_MODE))
        .isDeepEqualTo(new Object[][]{ { FLUSHED_IN_THE_MODE } });
    }

    /**
     * The rows of {@code compaction_history} and {@code peer_events} the node wrote in the DSE mode, whose sstables
     * have that mode's definitions of the tables, are read, and the tables compact.
     */
    private static void assertSystemTablesOfTheModeRead(IInvokableInstance instance)
    {
        String history = "SELECT count(*) FROM system.compaction_history WHERE keyspace_name = ? ALLOW FILTERING";
        assertThat((Long) instance.executeInternal(history, KEYSPACE)[0][0]).isPositive();
        Object[][] events = instance.executeInternal("SELECT hints_dropped FROM system.peer_events");
        assertThat(events).isNotEmpty();
        for (String table : new String[]{ "compaction_history", "peer_events" })
            instance.nodetoolResult("compact", SchemaConstants.SYSTEM_KEYSPACE_NAME, table).asserts().success();
        assertThat((Long) instance.executeInternal(history, KEYSPACE)[0][0]).isPositive();
        assertThat(instance.executeInternal("SELECT hints_dropped FROM system.peer_events")).isNotEmpty();
    }

    /** Writes and reads at ALL and lightweight transactions through every node, once the schema agrees. */
    private static void check(Cluster cluster, int[] key)
    {
        awaitSchemaAgreement(cluster);
        for (int node = 1; node <= NODES; node++)
        {
            int k = ++key[0];
            cluster.coordinator(node).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"),
                                              ConsistencyLevel.ALL, k, k);
            for (int reader = 1; reader <= NODES; reader++)
                assertThat(cluster.coordinator(reader).execute(withKeyspace("SELECT v FROM %s.t WHERE k = ?"),
                                                               ConsistencyLevel.ALL, k))
                .isDeepEqualTo(new Object[][]{ { k } });
            String insert = withKeyspace("INSERT INTO %s.lwt (k, v) VALUES (?, 0) IF NOT EXISTS");
            assertThat(cluster.coordinator(node).execute(insert, ConsistencyLevel.QUORUM, k)[0][0]).isEqualTo(true);
            String update = withKeyspace("UPDATE %s.lwt SET v = ? WHERE k = ? IF v = ?");
            for (int other = 1; other <= NODES; other++)
            {
                Object[][] rows = cluster.coordinator(other).execute(update, ConsistencyLevel.QUORUM,
                                                                     other, k, other - 1);
                assertThat(rows[0][0]).isEqualTo(true);
            }
        }
    }

    private static void createTableThrough(Cluster cluster, int node)
    {
        String table = "created_in_upgrading";
        cluster.coordinator(node).execute(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY)"),
                                          ConsistencyLevel.ALL);
        awaitSchemaAgreement(cluster);
        for (IInvokableInstance instance : cluster)
            assertThat(instance.callOnInstance(() -> Schema.instance.getTableMetadata(KEYSPACE, table) != null))
            .isTrue();
    }

    private static void awaitSchemaAgreement(Cluster cluster)
    {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SCHEMA_AGREEMENT_SECONDS);
        Set<UUID> versions = new HashSet<>();
        while (System.nanoTime() < deadline)
        {
            versions.clear();
            for (IInvokableInstance instance : cluster)
                versions.add(instance.callOnInstance(() -> Schema.instance.getVersion()));
            if (versions.size() == 1)
                return;
            Uninterruptibles.sleepUninterruptibly(100, TimeUnit.MILLISECONDS);
        }
        throw new AssertionError("no schema agreement after " + SCHEMA_AGREEMENT_SECONDS + " s: " + versions);
    }
}
