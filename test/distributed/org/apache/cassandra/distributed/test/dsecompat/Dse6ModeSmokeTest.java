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

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.awaitility.Awaitility;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.config.DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node running with {@code storage_compatibility_mode: DSE_6_8} writes what a DSE 6.8 node can read: trie
 * sstables of version {@code bb} with numeric generations, and SAI indexes of version {@code aa}. A node in another
 * storage mode keeps writing the current version with uuid identifiers. With {@code DSE_6_9}, the SAI indexes are of
 * version {@code ca}.
 * <p>
 * As on a real upgrade, the node enters the mode on a restart, on data it wrote before (first started without the
 * mode on DSE-readable storage settings).
 * <p>
 * The mode sets {@code cassandra.trie_index_format_version} as a system property, which the in-JVM
 * instances share: every test restores it, so that the order of the tests does not matter. The tests run
 * in name order, the DSE 6 ones first, so that a leak of the property into the other one would fail it.
 */
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class Dse6ModeSmokeTest extends TestBaseImpl
{
    @After
    public void clearTrieVersion()
    {
        // the WithProperties of each test restores the property already; this also covers a test that forgets it,
        // since an instance in the DSE 6 mode sets it in the JVM it shares with the other instances
        TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
    }

    @Test
    public void formerDse69NodeWritesCaIndexes() throws Throwable
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = startInDseMode("DSE_6_9");
             WithProperties ddl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
        {
            buildIndexOverFlushedData(cluster, "-SAI+ca+", "-SAI+ca+u_idx+ColumnComplete.db");

            NodeToolResult status = cluster.get(1).nodetoolResult("compatstatus");
            status.asserts().success();
            assertThat(status.getStdout()).contains("Storage compatibility mode   : DSE_6_9");
            assertThat(status.getStdout()).contains("SSTable format written       : bti-bb");
            String announced = "Running in storage_compatibility_mode DSE_6_9: the node writes trie bb sstables";
            assertThat(cluster.get(1).logs().grep(announced).getResult()).hasSize(1);
        }
    }

    @Test
    public void formerDseNodeWritesWhatItsDseReleaseReads() throws Throwable
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = startInDseMode("DSE_6_8"))
        {
            List<String> dataFiles;
            try (WithProperties ddl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                dataFiles = writeAndFlush(cluster, true);
                buildIndexOverFlushedData(cluster, "-SAI_", "-SAI_u_idx_ColumnComplete.db");
            }
            // one sstable per data directory of the instance: trie version bb, numeric generations
            List<String> data = dataFiles.stream().filter(f -> f.endsWith("-Data.db")).collect(Collectors.toList());
            assertThat(data).isNotEmpty();
            assertThat(data).allMatch(f -> f.matches("bb-[0-9]+-bti-Data\\.db"),
                                      "trie version bb, numeric generation: " + data);
            // SAI components of version aa, which use the names of that version
            List<String> sai = dataFiles.stream().filter(f -> f.contains("-SAI")).collect(Collectors.toList());
            assertThat(sai).isNotEmpty();
            assertThat(sai).allMatch(f -> f.matches("bb-[0-9]+-bti-SAI_[^+]+\\.db"), "SAI version aa: " + sai);

            NodeToolResult status = cluster.get(1).nodetoolResult("compatstatus");
            status.asserts().success();
            String out = status.getStdout();
            assertThat(out).contains("Storage compatibility mode   : DSE_6_8");
            assertThat(out).contains("SSTable format written       : bti-bb");

            // announced once the written version is verified, with that version: once, at the start in the mode
            String announced = "Running in storage_compatibility_mode DSE_6_8: the node writes trie bb sstables with " +
                               "numeric generations and requires paxos_variant v1; it speaks with DSE 6 peers the " +
                               "pre-4.0 internode dialect DSE uses with non-DSE peers, until " +
                               "storage_compatibility_mode is changed";
            assertThat(cluster.get(1).logs().grep(announced).getResult()).hasSize(1);
        }
    }

    @Test
    public void nonDseStorageModeIsUnchanged() throws Throwable
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = init(Cluster.build(1)
                                           .withDynamicPortAllocation(true)
                                           .withConfig(c -> c.set("storage_compatibility_mode", "HCD_1"))
                                           .start()))
        {
            NodeToolResult status = cluster.get(1).nodetoolResult("compatstatus");
            status.asserts().success();
            assertThat(status.getStdout()).contains("Storage compatibility mode   : HCD_1");
            assertThat(status.getStdout()).contains("SSTable format written       : bti-cc");
            assertThat(cluster.get(1).logs().grep("Running in storage_compatibility_mode").getResult()).isEmpty();
            List<String> lines = Arrays.stream(status.getStdout().split("\n")).map(String::trim).collect(Collectors.toList());
            assertThat(lines).anyMatch(l -> l.startsWith("Peers with a known version"));

            List<String> dataFiles = writeAndFlush(cluster, true);
            // the default trie version, cc, and uuid sstable identifiers (enabled by the in-JVM default configuration)
            List<String> data = dataFiles.stream().filter(f -> f.endsWith("-Data.db")).collect(Collectors.toList());
            assertThat(data).isNotEmpty();
            assertThat(data).allMatch(f -> f.matches("cc-[0-9a-z]{4}_[0-9a-z]{4}_[0-9a-z]{18}-bti-Data\\.db"),
                                      "trie version cc, uuid identifier: " + data);
            // SAI components of the default version
            String saiVersion = "-SAI+" + SAI_CURRENT_VERSION.getString() + "+";
            List<String> sai = dataFiles.stream().filter(f -> f.contains("-SAI")).collect(Collectors.toList());
            assertThat(sai).isNotEmpty();
            assertThat(sai).allMatch(f -> f.contains(saiVersion), "SAI version " + saiVersion + ": " + sai);
        }
    }

    /**
     * Starts a node in the given DSE 6 mode, on data it wrote before without the mode on DSE-readable storage settings.
     */
    private static Cluster startInDseMode(String mode) throws Throwable
    {
        Cluster cluster = Cluster.build(1)
                                 .withDynamicPortAllocation(true)
                                 .withConfig(c -> c.set("storage_compatibility_mode", "HCD_1")
                                                   .set("uuid_sstable_identifiers_enabled", false))
                                 .createWithoutStarting();
        try
        {
            String bbVersion = DSE_6_TRIE_INDEX_FORMAT_VERSION;
            try (WithProperties bb = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, bbVersion))
            {
                cluster.startup();
                init(cluster);
            }
            cluster.get(1).shutdown().get();
            cluster.get(1).config().set("storage_compatibility_mode", mode)
                                   .set("uuid_sstable_identifiers_enabled", true); // forced off by the mode
            cluster.get(1).startup();
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }

    /**
     * Writes and flushes rows of a new table, creates an SAI index built over the flushed sstables, writes and flushes
     * again, and checks that every sstable of the table is of trie version bb with a numeric generation and has the
     * completion marker of the index, and that every SAI file has the name form of the expected version.
     */
    private static void buildIndexOverFlushedData(Cluster cluster, String saiForm, String completionMarker)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.u (id int PRIMARY KEY, v text)"));
        String insert = withKeyspace("INSERT INTO %s.u (id, v) VALUES (?, ?)");
        for (int i = 0; i < 10; i++)
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ONE, i, "v" + i);
        cluster.get(1).flush(KEYSPACE);
        List<String> built = tableFiles(cluster, "u").stream()
                                                     .filter(f -> f.endsWith("-Data.db"))
                                                     .collect(Collectors.toList());
        assertThat(built).isNotEmpty();

        cluster.schemaChange(withKeyspace("CREATE INDEX u_idx ON %s.u (v) USING 'sai'"));
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(1).callOnInstance(() -> {
            SecondaryIndexManager indexManager = Keyspace.open(KEYSPACE).getColumnFamilyStore("u").indexManager;
            return indexManager.isIndexQueryable(indexManager.getIndexByName("u_idx"));
        }));
        cluster.coordinator(1).execute(insert, ConsistencyLevel.ONE, 10, "v10");
        cluster.get(1).flush(KEYSPACE);

        List<String> files = tableFiles(cluster, "u");
        List<String> data = files.stream().filter(f -> f.endsWith("-Data.db")).collect(Collectors.toList());
        assertThat(data).containsAll(built).hasSizeGreaterThan(built.size());
        assertThat(data).allMatch(f -> f.matches("bb-[0-9]+-bti-Data\\.db"),
                                  "trie version bb, numeric generation: " + data);
        for (String f : data)
            assertThat(files).contains(f.replace("-Data.db", completionMarker));
        List<String> sai = files.stream().filter(f -> f.contains("-SAI")).collect(Collectors.toList());
        assertThat(sai).isNotEmpty();
        assertThat(sai).allMatch(f -> f.contains(saiForm), "SAI version " + saiForm + ": " + sai);
    }

    /** The names of the files of a table of the keyspace, in every data directory of the instance. */
    private static List<String> tableFiles(Cluster cluster, String table)
    {
        return cluster.get(1).callOnInstance(() -> {
            List<String> files = new ArrayList<>();
            for (Object dir : DatabaseDescriptor.getAllDataFileLocations())
            {
                File ks = new File(dir.toString(), TestBaseImpl.KEYSPACE);
                File[] tables = ks.listFiles((d, name) -> name.startsWith(table + '-'));
                if (tables != null)
                    for (File t : tables)
                        files.addAll(Arrays.asList(t.list()));
            }
            return files;
        });
    }

    /**
     * Writes a few rows to a new table, with an SAI index on request, flushes it and returns the names of the data
     * files of the keyspace, with the SAI components when there is an index.
     */
    private static List<String> writeAndFlush(Cluster cluster, boolean saiIndex)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (id int PRIMARY KEY, v text)"));
        if (saiIndex)
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t(v) USING 'StorageAttachedIndex'"));
        for (int i = 0; i < 10; i++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (id, v) VALUES (?, ?)"),
                                           ConsistencyLevel.ONE, i, "v" + i);
        cluster.get(1).flush(KEYSPACE);

        List<String> dataFiles = cluster.get(1).callOnInstance(() -> {
            List<String> files = new ArrayList<>();
            for (Object dir : DatabaseDescriptor.getAllDataFileLocations())
            {
                File ks = new File(dir.toString(), TestBaseImpl.KEYSPACE);
                File[] tables = ks.listFiles();
                if (tables == null)
                    continue;
                for (File table : tables)
                    for (String f : table.list())
                        if (f.endsWith("-Data.db") || (saiIndex && f.contains("-SAI")))
                            files.add(f);
            }
            return files;
        });
        assertThat(dataFiles).isNotEmpty();
        return dataFiles;
    }
}
