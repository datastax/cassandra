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
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Dse51SystemTables;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.service.DseUpgradeMarker;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A cluster of nodes of this software in {@code storage_compatibility_mode: DSE_5_1}, on the storage settings the
 * mode requires, starts, writes, flushes and restarts: each node writes big {@code nb} sstables with numeric
 * generations, writes the upgrade marker once, at its first start, and is not refused by it when it starts
 * again in the mode, and replays its own commit log segments at the restart, not as DSE 5.1's. The nodes talk
 * to each other as nodes of this software: the mode speaks no pre-4.0 dialect yet. A node in the mode also starts on
 * the {@code system.local} and {@code system.peers} sstables DSE 5.1.51 wrote.
 */
public class Dse51ModeSmokeTest extends TestBaseImpl
{
    private static final int NODES = 2;
    private static final int ROWS = 10;
    /** Added to the generations of the sstables DSE 5.1.51 wrote, so that they are above those of the node. */
    private static final int CAPTURED_GENERATION_OFFSET = 1000;

    @Test
    public void aClusterInTheModeStartsWritesFlushesAndRestarts() throws Throwable
    {
        try (Cluster cluster = Cluster.build(NODES)
                                      .withDynamicPortAllocation(true)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("storage_compatibility_mode", "DSE_5_1")
                                                        .set("sstable", Map.of("selected_format", "big")))
                                      .start())
        {
            init(cluster, NODES);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (id int PRIMARY KEY, v text)"));
            for (int i = 0; i < ROWS; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (id, v) VALUES (?, ?)"),
                                               ConsistencyLevel.ALL, i, "v" + i);
            for (int node = 1; node <= NODES; node++)
            {
                IInvokableInstance instance = cluster.get(node);
                instance.flush(KEYSPACE);
                assertThat(instance.callOnInstance(DseCompat::isDse51)).isTrue();
                List<String> dataFiles = dataFiles(instance);
                assertThat(dataFiles).isNotEmpty()
                                     .allMatch(f -> f.matches("nb-[0-9]+-big-Data\\.db"),
                                               "big nb, numeric generation: " + dataFiles);
                assertMarker(instance);
            }

            for (int node = 1; node <= NODES; node++)
            {
                IInvokableInstance instance = cluster.get(node);
                instance.shutdown().get();
                instance.startup();
                assertMarker(instance);
                // written at the first start only
                assertThat(instance.logs().grep("Wrote the DSE 5.1 upgrade marker ").getResult()).hasSize(1);
                // the segments the node wrote in the mode (version 7) are replayed as its own, not as DSE 5.1's
                assertThat(instance.logs().grep("Deleted DataStax Enterprise").getResult()).isEmpty();
            }
            // the nodes see each other up before the read at ALL
            ClusterUtils.awaitRingStatus(cluster.get(2), cluster.get(1), "Up");
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(2), "Up");
            assertThat(cluster.coordinator(2).execute(withKeyspace("SELECT count(*) FROM %s.t"), ConsistencyLevel.ALL))
            .isDeepEqualTo(new Object[][]{ { (long) ROWS } });
        }
    }

    /**
     * A node in the mode starts on the {@code system.local} and {@code system.peers} sstables a DSE 5.1.51 node wrote
     * (the compacted ones of node 1 of the DSE 5.1.51 fixtures), copied into its data directory while it is down: the
     * start reads them with the five columns DSE 5.1 adds skipped and migrates both peers to {@code peers_v2}.
     */
    @Test
    public void aNodeInTheModeStartsOnTheSystemSSTablesDse51Wrote() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withDynamicPortAllocation(true)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("storage_compatibility_mode", "DSE_5_1")
                                                        .set("sstable", Map.of("selected_format", "big")))
                                      .start())
        {
            IInvokableInstance instance = cluster.get(1);
            String dataDirectory = instance.callOnInstance(() -> DatabaseDescriptor.getAllDataFileLocations()[0]
                                                                                   .absolutePath());
            instance.shutdown().get();

            Path captured = DseFixtures.dse51().systemSSTables(true);
            for (String table : List.of("local", "peers"))
            {
                Path from = DseFixtures.dse51().tableDirectory(captured, table);
                // the table ids of system.local and system.peers are the same in DSE 5.1 and in this software
                Path to = Path.of(dataDirectory, "system", from.getFileName().toString());
                assertThat(to).isDirectory();
                for (Path file : DseFixtures.dse51().sstableComponents(from))
                {
                    // a generation above those of the node: me-<generation>-big-<component>
                    String[] parts = file.getFileName().toString().split("-", 4);
                    String name = parts[0] + '-' + (CAPTURED_GENERATION_OFFSET + Integer.parseInt(parts[1])) + '-' +
                                  parts[2] + '-' + parts[3];
                    Files.copy(file, to.resolve(name));
                }
            }

            instance.startup();
            assertMarker(instance);
            for (String table : List.of("system.local", "system.peers"))
            {
                List<String> columns = instance.callOnInstance(() -> {
                    List<String> names = new ArrayList<>();
                    QueryProcessor.executeInternal("SELECT * FROM " + table).metadata()
                                  .forEach(c -> names.add(c.name.toString()));
                    return names;
                });
                assertThat(columns).as(table).doesNotContainAnyElementsOf(Dse51SystemTables.COLUMNS.keySet());
            }
            Map<String, Set<String>> tokens = Map.of("127.0.51.12", Set.of("-1824726619835567993"),
                                                     "127.0.51.13", Set.of("-2751153962405162262"));
            for (String table : List.of("system.peers", "system.peers_v2"))
            {
                Map<String, Set<String>> found = new HashMap<>();
                for (Object[] peer : instance.executeInternal("SELECT peer, release_version, tokens FROM " + table))
                {
                    assertThat(peer[1]).as("release of %s in %s", peer[0], table)
                                       .isEqualTo(Dse51Fixtures.RELEASE_VERSION);
                    Set<String> peerTokens = new HashSet<>();
                    for (Object token : (Set<?>) peer[2])
                        peerTokens.add(token.toString());
                    found.put(((InetAddress) peer[0]).getHostAddress(), peerTokens);
                }
                assertThat(found).as(table).isEqualTo(tokens);
            }
        }
    }

    /** The node has the upgrade marker, naming DSE 5.1. */
    private static void assertMarker(IInvokableInstance instance)
    {
        assertThat(instance.callOnInstance(() -> {
            try
            {
                return Files.readString(DseUpgradeMarker.path());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        })).startsWith("DSE 5.1 in-place upgrade in progress");
    }

    /** The names of the data files of the test keyspace on the instance. */
    private static List<String> dataFiles(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            List<String> files = new ArrayList<>();
            for (File dir : DatabaseDescriptor.getAllDataFileLocations())
            {
                File[] tables = dir.resolve(TestBaseImpl.KEYSPACE).tryList();
                if (tables == null)
                    continue;
                for (File table : tables)
                {
                    String[] names = table.tryListNames();
                    if (names == null)
                        continue;
                    for (String f : names)
                        if (f.endsWith("-Data.db"))
                            files.add(f);
                }
            }
            return files;
        });
    }
}
