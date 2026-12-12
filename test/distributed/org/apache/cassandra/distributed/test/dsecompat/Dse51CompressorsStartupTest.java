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

import java.io.IOException;
import java.util.Map;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.net.DseCompat;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in {@code storage_compatibility_mode: DSE_5_1} refuses to start, once its schema is loaded, while a table is
 * compressed with a compressor DSE 5.1 does not read, and starts while every table uses one DSE 5.1 reads. The node
 * first runs without the mode, on the storage settings the mode requires, then is restarted in it. In the mode a
 * {@code CREATE TABLE} with such a compressor is refused when it runs, {@code allow_ddl} or not.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse51CompressorsStartupTest extends TestBaseImpl
{
    @Test
    public void aTableCompressedWithZstdRefusesTheStartInTheMode() throws Throwable
    {
        try (Cluster cluster = dse51ReadyCluster())
        {
            init(cluster);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.zstd (k int PRIMARY KEY, v int) " +
                                              "WITH compression = {'class': 'ZstdCompressor'}"));
            IInvokableInstance node = restartedInTheMode(cluster, false);
            assertThatThrownBy(node::startup)
            .hasStackTraceContaining("storage_compatibility_mode DSE_5_1 refuses starting with compressors DSE 5.1 " +
                                     "does not read: DSE could not read what it writes after a rollback; found: [" +
                                     KEYSPACE + ".zstd (ZstdCompressor)]");
        }
    }

    /**
     * In the mode, with {@code allow_ddl}, a {@code CREATE TABLE} with Zstd is refused when the statement runs, so that
     * the table never reaches the schema and the next start; one with LZ4 runs.
     */
    @Test
    public void aCreateTableWithZstdIsRefusedInTheModeWithAllowDdl() throws Throwable
    {
        try (Cluster cluster = dse51ReadyCluster())
        {
            init(cluster);
            restartedInTheMode(cluster, true);
            try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                String zstd = withKeyspace("CREATE TABLE %s.zstd (k int PRIMARY KEY, v int) " +
                                           "WITH compression = {'class': 'ZstdCompressor'}");
                assertThatThrownBy(() -> cluster.coordinator(1).execute(zstd, ConsistencyLevel.ONE))
                .hasMessageContaining("storage_compatibility_mode DSE_5_1 refuses compressors DSE 5.1 does not read: " +
                                      "DSE could not read what it writes after a rollback; found: [" + KEYSPACE +
                                      ".zstd (ZstdCompressor)]");
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.lz4 (k int PRIMARY KEY, v int) " +
                                                  "WITH compression = {'class': 'LZ4Compressor'}"));
            }
            IInvokableInstance node = cluster.get(1);
            assertThat(node.callOnInstance(() -> Keyspace.open(KEYSPACE).getMetadata().getTableOrViewNullable("zstd")
                                                 == null)).isTrue();
            assertThat(node.callOnInstance(() -> Keyspace.open(KEYSPACE).getMetadata().getTableOrViewNullable("lz4")
                                                 != null)).isTrue();
            // the node starts in the mode again
            node.shutdown().get();
            node.startup();
            assertThat(node.callOnInstance(DseCompat::isDse51)).isTrue();
        }
    }

    @Test
    public void tablesCompressedAsDse51ReadsStartInTheMode() throws Throwable
    {
        try (Cluster cluster = dse51ReadyCluster())
        {
            init(cluster);
            for (String compressor : new String[]{ "LZ4Compressor", "SnappyCompressor", "DeflateCompressor" })
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + compressor.toLowerCase() +
                                                  " (k int PRIMARY KEY, v int) WITH compression = {'class': '" +
                                                  compressor + "'}"));
            IInvokableInstance node = restartedInTheMode(cluster, true);
            assertThat(node.callOnInstance(DseCompat::isDse51)).isTrue();
            // announced once, at the start in the mode, with the version the node writes
            assertThat(node.logs().grep("Running in storage_compatibility_mode DSE_5_1: the node writes big me " +
                                        "sstables with numeric generations").getResult())
            .hasSize(1);
        }
    }

    /** One node of this software, started without the mode on the storage settings DSE_5_1 requires. */
    private static Cluster dse51ReadyCluster() throws IOException
    {
        return Cluster.build(1)
                      .withDynamicPortAllocation(true)
                      .withConfig(c -> c.set("storage_compatibility_mode", "HCD_1")
                                        .set("uuid_sstable_identifiers_enabled", false)
                                        .set("sstable", Map.of("selected_format", "big")))
                      .start();
    }

    /** Stops the node, sets DSE_5_1 in its configuration and, when {@code start}, starts it again. */
    private static IInvokableInstance restartedInTheMode(Cluster cluster, boolean start) throws Exception
    {
        IInvokableInstance node = cluster.get(1);
        node.shutdown().get();
        node.config().set("storage_compatibility_mode", "DSE_5_1");
        if (start)
            node.startup();
        return node;
    }
}
