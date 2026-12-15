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
import java.nio.ByteBuffer;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Dse51SystemTables;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspaceTables;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A cluster of nodes of this software in {@code storage_compatibility_mode: DSE_5_1}, on the storage settings the
 * mode requires, started without the mode first and restarted in it, as upgraded DSE 5.1 nodes, writes, flushes and
 * restarts: each node writes big {@code me} sstables with numeric generations, writes the upgrade marker once, at its
 * first start in the mode, and is not refused by it when it starts again in the mode, and replays its own commit log
 * segments at the restarts, not as DSE 5.1's. The nodes talk to each other as nodes of this software, at their own
 * messaging version: GROUP BY queries with paging, logged batches and lightweight transactions run between them, while
 * the schema is frozen and the property lifts the freeze. A node in the mode also starts on the {@code system.local}
 * and {@code system.peers} sstables DSE 5.1.51 wrote, and gossips its DSE state in DSE 5.1's form. For a rollback in
 * place, a node in the mode writes no row of {@code system_schema} and only big {@code me} sstables.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse51ModeSmokeTest extends TestBaseImpl
{
    private static final int NODES = 2;
    private static final int ROWS = 10;
    /** Added to the generations of the sstables DSE 5.1.51 wrote, so that they are above those of the node. */
    private static final int CAPTURED_GENERATION_OFFSET = 1000;

    @Test
    public void aClusterInTheModeStartsWritesFlushesAndRestarts() throws Throwable
    {
        try (Cluster cluster = upgradedNodes(NODES, "CREATE TABLE %s.t (id int PRIMARY KEY, v text)"))
        {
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
                                     .allMatch(f -> f.matches("me-[0-9]+-big-Data\\.db"),
                                               "big me, numeric generation: " + dataFiles);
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

            // node 1 gossips its DSE state in DSE 5.1's form at ordinal 9, and no state above INDEX_STATUS (DSE 5.1
            // knows up to 24)
            Map<Integer, String> gossiped = cluster.get(1).callOnInstance(() -> {
                EndpointState state =
                    Gossiper.instance.getEndpointStateForEndpoint(FBUtilities.getBroadcastAddressAndPort());
                Map<Integer, String> byOrdinal = new HashMap<>();
                for (Map.Entry<ApplicationState, VersionedValue> e : state.states())
                    byOrdinal.put(e.getKey().ordinal(), e.getValue().value);
                return byOrdinal;
            });
            assertThat(ApplicationState.X_11_PADDING.ordinal()).isEqualTo(9);
            assertThat(gossiped).containsEntry(9, "{\"dse_version\":\"5.1.51\",\"graph\":false," +
                                                  "\"workload\":\"Cassandra\",\"workloads\":\"Cassandra\"," +
                                                  "\"active\":\"true\"}");
            assertThat(gossiped.keySet()).allMatch(ordinal -> ordinal <= ApplicationState.INDEX_STATUS.ordinal());
        }
    }

    /**
     * The messaging between nodes of this software in the mode, which opens the pre-4.0 code paths only below 4.0:
     * GROUP BY queries, paged, logged batches and lightweight transactions (Paxos v1, the variant of the mode) run at
     * ALL and SERIAL; a schema change is refused, with the text of the mode, and the property lifts the freeze.
     */
    @Test
    public void theNodesInTheModeServeGroupByBatchesAndLightweightTransactions() throws Throwable
    {
        try (Cluster cluster = upgradedNodes(NODES, "CREATE TABLE %s.g (pk int, ck int, v int, PRIMARY KEY (pk, ck))",
                                             "CREATE TABLE %s.lwt (id int PRIMARY KEY, v int)"))
        {
            for (int pk = 0; pk < 4; pk++)
                for (int ck = 0; ck < 5; ck++)
                    cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.g (pk, ck, v) VALUES (?, ?, ?)"),
                                                   ConsistencyLevel.ALL, pk, ck, pk * 10 + ck);
            // GROUP BY, at ALL across both nodes, paged two rows at a time
            String groupBy = withKeyspace("SELECT pk, count(*) FROM %s.g GROUP BY pk");
            Object[][] groups = toArray(cluster.coordinator(2).executeWithPaging(groupBy, ConsistencyLevel.ALL, 2));
            assertThat(groups).hasNumberOfRows(4);
            for (Object[] group : groups)
                assertThat(group[1]).isEqualTo(5L);
            // a logged batch
            cluster.coordinator(1).execute("BEGIN BATCH " +
                                           withKeyspace("INSERT INTO %s.g (pk, ck, v) VALUES (9, 0, 90); ") +
                                           withKeyspace("INSERT INTO %s.lwt (id, v) VALUES (9, 9); ") +
                                           "APPLY BATCH", ConsistencyLevel.ALL);
            assertThat(cluster.coordinator(2).execute(withKeyspace("SELECT v FROM %s.lwt WHERE id = 9"),
                                                      ConsistencyLevel.ALL))
            .isDeepEqualTo(new Object[][]{ { 9 } });
            // lightweight transactions
            String insert = withKeyspace("INSERT INTO %s.lwt (id, v) VALUES (1, 1) IF NOT EXISTS");
            Object[][] applied = cluster.coordinator(1).execute(insert, ConsistencyLevel.QUORUM);
            assertThat(applied[0][0]).isEqualTo(true);
            applied = cluster.coordinator(2).execute(withKeyspace("UPDATE %s.lwt SET v = 2 WHERE id = 1 IF v = 1"),
                                                     ConsistencyLevel.QUORUM);
            assertThat(applied[0][0]).isEqualTo(true);
            assertThat(cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.lwt WHERE id = 1"),
                                                      ConsistencyLevel.SERIAL))
            .isDeepEqualTo(new Object[][]{ { 2 } });

            // the schema is frozen
            String alter = withKeyspace("ALTER TABLE %s.g ADD w int");
            assertThatThrownBy(() -> cluster.coordinator(1).execute(alter, ConsistencyLevel.ALL))
            .hasMessageContaining("storage_compatibility_mode DSE_5_1 refuses schema change: it is not available " +
                                  "while the upgrade from DSE is in progress");
            try (WithProperties properties = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                cluster.coordinator(1).execute(withKeyspace("ALTER TABLE %s.g ADD w int"), ConsistencyLevel.ALL);
            }
        }
    }

    /**
     * What a node in the mode leaves for DSE 5.1 to start on in place: after writes, a compaction and a lightweight
     * transaction, a flush of every table (as a drain does) and a stop, without automatic compactions in the mode, no
     * row of {@code system_schema} was written in the mode (no sstable of the keyspace written in the mode, its rows
     * unchanged and every sstable of it with a maximum timestamp before the start in the mode), and every sstable
     * written in the mode, in every keyspace ({@code system.paxos} and {@code system.compaction_history} included), is
     * a big {@code me} sstable with a numeric generation. The commit log segments, of version 7, are removed by the
     * rollback after a drain, as by the rollback with the snapshot.
     */
    @Test
    public void aNodeInTheModeWritesNoSchemaRowAndOnlyMeSSTables() throws Throwable
    {
        Map<String, List<String>> schemaRows = new HashMap<>();
        Set<String> before = new HashSet<>();
        long[] modeStartMicros = new long[1];
        BeforeTheSwitch beforeTheStop = instance -> schemaRows.putAll(schemaRows(instance));
        BeforeTheSwitch afterTheStop = instance -> {
            before.addAll(allDataFiles(instance));
            modeStartMicros[0] = FBUtilities.timestampMicros();
            instance.config().set("autocompaction_on_startup_enabled", false);
        };
        try (Cluster cluster = upgradedNodes(1, beforeTheStop, afterTheStop,
                                             "CREATE TABLE %s.t (id int PRIMARY KEY, v text)"))
        {
            IInvokableInstance instance = cluster.get(1);
            for (int i = 0; i < ROWS; i++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (id, v) VALUES (?, ?)"),
                                               ConsistencyLevel.ALL, i, "v" + i);
                if (i % 3 == 0)
                    instance.flush(KEYSPACE);
            }
            // compaction_history, and a lightweight transaction for system.paxos
            instance.nodetoolResult("compact", KEYSPACE, "t").asserts().success();
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t SET v = 'w' WHERE id = 1 IF v = 'v1'"),
                                           ConsistencyLevel.QUORUM);
            instance.nodetoolResult("flush").asserts().success();
            instance.shutdown().get();

            List<String> written = new ArrayList<>(allDataFiles(instance));
            written.removeAll(before);
            assertThat(written).anyMatch(f -> f.startsWith("system/paxos-"))
                               .anyMatch(f -> f.startsWith("system/compaction_history-"))
                               .anyMatch(f -> f.startsWith(KEYSPACE + '/'))
                               .noneMatch(f -> f.startsWith(SchemaConstants.SCHEMA_KEYSPACE_NAME + '/'))
                               .allMatch(f -> f.matches("[^/]+/[^/]+/me-[0-9]+-big-Data\\.db"),
                                         "big me, numeric generation: " + written);

            instance.startup();
            assertThat(schemaRows(instance)).isEqualTo(schemaRows);
            Map<String, Long> schemaMaxTimestamps = instance.callOnInstance(() -> {
                Map<String, Long> max = new HashMap<>();
                for (ColumnFamilyStore cfs : Keyspace.open(SchemaConstants.SCHEMA_KEYSPACE_NAME)
                                                     .getColumnFamilyStores())
                    for (SSTableReader sstable : cfs.getLiveSSTables())
                        max.merge(cfs.name, sstable.getMaxTimestamp(), Math::max);
                return max;
            });
            assertThat(schemaMaxTimestamps).containsKeys("keyspaces", "tables", "columns");
            assertThat(schemaMaxTimestamps).allSatisfy((table, max) -> assertThat(max).as(table)
                                                                                      .isLessThan(modeStartMicros[0]));
        }
    }

    /** The rows of every table of {@code system_schema}, by table. */
    private static Map<String, List<String>> schemaRows(IInvokableInstance instance)
    {
        Map<String, List<String>> rows = new HashMap<>();
        for (String table : SchemaKeyspaceTables.ALL)
        {
            List<String> tableRows = new ArrayList<>();
            for (Object[] row : instance.executeInternal("SELECT * FROM system_schema." + table))
            {
                List<String> values = new ArrayList<>();
                for (Object value : row)
                    values.add(value instanceof ByteBuffer ? ByteBufferUtil.bytesToHex((ByteBuffer) value)
                                                           : String.valueOf(value));
                tableRows.add(values.toString());
            }
            rows.put(table, tableRows);
        }
        return rows;
    }

    /** The Data.db files of every keyspace of the instance, as {@code <keyspace>/<table dir>/<file>}. */
    private static List<String> allDataFiles(IInvokableInstance instance)
    {
        List<String> files = new ArrayList<>();
        for (String directory : (String[]) instance.config().get("data_file_directories"))
        {
            Path root = Path.of(directory);
            if (!Files.isDirectory(root))
                continue;
            try (Stream<Path> paths = Files.walk(root))
            {
                paths.filter(p -> p.getFileName().toString().endsWith("-Data.db"))
                     .filter(p -> root.relativize(p).getNameCount() == 3)
                     .forEach(p -> files.add(root.relativize(p).toString()));
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
        return files;
    }

    /**
     * Nodes of this software, started without the mode on the storage settings it requires, with the test keyspace and
     * the tables of {@code schema} created then, and restarted in {@code DSE_5_1}: the restart of an upgraded DSE 5.1
     * node, which has joined its ring (a node in the mode does not bootstrap, the guards refuse it) and whose schema is
     * frozen in the mode.
     */
    private static Cluster upgradedNodes(int nodes, String... schema) throws Throwable
    {
        return upgradedNodes(nodes, instance -> {}, instance -> {}, schema);
    }

    /** Runs on each node before its restart in the mode. */
    @FunctionalInterface
    private interface BeforeTheSwitch
    {
        void run(IInvokableInstance instance);
    }

    /**
     * {@link #upgradedNodes(int, String...)}, with {@code beforeTheStop} run on each node while it is up without the
     * mode, and {@code afterTheStop} once it is stopped, before it starts in the mode.
     */
    private static Cluster upgradedNodes(int nodes, BeforeTheSwitch beforeTheStop, BeforeTheSwitch afterTheStop,
                                         String... schema) throws Throwable
    {
        Cluster cluster = Cluster.build(nodes)
                                 .withDynamicPortAllocation(true)
                                 .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                   .set("storage_compatibility_mode", "HCD_1")
                                                   .set("uuid_sstable_identifiers_enabled", false)
                                                   .set("sstable", Map.of("selected_format", "big")))
                                 .start();
        try
        {
            init(cluster, nodes);
            for (String statement : schema)
                cluster.schemaChange(withKeyspace(statement));
            for (int node = 1; node <= nodes; node++)
            {
                IInvokableInstance instance = cluster.get(node);
                beforeTheStop.run(instance);
                instance.shutdown().get();
                afterTheStop.run(instance);
                instance.config().set("storage_compatibility_mode", "DSE_5_1");
                instance.startup();
            }
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }

    private static Object[][] toArray(Iterator<Object[]> rows)
    {
        List<Object[]> list = new ArrayList<>();
        rows.forEachRemaining(list::add);
        return list.toArray(new Object[0][]);
    }

    /**
     * A node in the mode starts on the {@code system.local} and {@code system.peers} sstables a DSE 5.1.51 node wrote
     * (the compacted ones of node 1 of the DSE 5.1.51 fixtures), copied into its data directory while it is down: the
     * start reads them with the five columns DSE 5.1 adds skipped and migrates both peers to {@code peers_v2}.
     */
    @Test
    public void aNodeInTheModeStartsOnTheSystemSSTablesDse51Wrote() throws Throwable
    {
        try (Cluster cluster = upgradedNodes(1))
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

    /**
     * With a replica down, the writes at ONE are stored in hints files of version 1, named and started as DSE 5.1
     * reads them, and delivered once the replica is back. A hints file of version 1 the node wrote in the mode, kept by
     * the paused dispatch while the replica switches to {@code UPGRADING}, is delivered once the node has switched too,
     * as {@link Dse51ModeToUpgradingTest} switches nodes (each stopped, its files of the upgrade deleted, started in
     * UPGRADING).
     */
    @Test
    public void theHintsOfTheModeAreOfVersion1AndDeliveredInTheModeAndAfterTheSwitchToUpgrading() throws Throwable
    {
        try (Cluster cluster = upgradedNodes(NODES, "CREATE TABLE %s.h (id int PRIMARY KEY, v text)"))
        {
            IInvokableInstance coordinator = cluster.get(1);
            IInvokableInstance replica = cluster.get(2);
            String replicaHostId = replica.callOnInstance(() -> StorageService.instance.getLocalHostUUID().toString());
            Path hints = Path.of(coordinator.callOnInstance(() -> DatabaseDescriptor.getHintsDirectory()
                                                                                    .absolutePath()));

            replica.shutdown().get();
            ClusterUtils.awaitRingStatus(coordinator, replica, "Down");
            writeAtOne(cluster, 0);
            coordinator.runOnInstance(() -> {
                UUID target = UUID.fromString(replicaHostId);
                HintsService.instance.flushAndFsyncBlockingly(List.of(target));
            });
            assertHintsFilesOfVersion1(hints, replicaHostId);

            replica.startup();
            awaitHintsDelivered(coordinator, replica, ROWS);

            // the switch to UPGRADING, the replica first, with a file of version 1 left on the coordinator: written in
            // the mode, closed when the coordinator stops
            replica.shutdown().get();
            ClusterUtils.awaitRingStatus(coordinator, replica, "Down");
            writeAtOne(cluster, ROWS);
            coordinator.runOnInstance(() -> HintsService.instance.pauseDispatch());
            replica.startup();
            ClusterUtils.awaitRingStatus(coordinator, replica, "Up");
            for (IInvokableInstance instance : List.of(replica, coordinator))
            {
                List<String> files = instance.callOnInstance(Dse51ModeToUpgradingTest.UPGRADE_FILES);
                instance.shutdown().get();
                if (instance == coordinator)
                {
                    assertHintsFilesOfVersion1(hints, replicaHostId);
                    // the paused dispatch delivered none of the second rows
                    Object[][] count = replica.executeInternal(withKeyspace("SELECT count(*) FROM %s.h"));
                    assertThat(count[0][0]).isEqualTo((long) ROWS);
                }
                for (String file : files)
                    Files.deleteIfExists(Path.of(file));
                instance.config().set("storage_compatibility_mode", "UPGRADING");
                instance.startup();
                assertThat(instance.callOnInstance(DseCompat::isDse51)).isFalse();
            }
            awaitHintsDelivered(coordinator, replica, 2 * ROWS);
        }
    }

    /** {@link #ROWS} rows from {@code first} on, written through node 1 at ONE. */
    private static void writeAtOne(Cluster cluster, int first)
    {
        for (int i = first; i < first + ROWS; i++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.h (id, v) VALUES (?, ?)"),
                                           ConsistencyLevel.ONE, i, "v" + i);
    }

    /** The hints files for the host in the directory: at least one, each named and started as version 1. */
    private static void assertHintsFilesOfVersion1(Path directory, String hostId) throws IOException
    {
        List<String> descriptors = new ArrayList<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(directory))
        {
            for (Path file : files)
            {
                String name = file.getFileName().toString();
                if (name.startsWith(hostId) && name.endsWith(".hints") && !name.endsWith("-Statistics.hints"))
                    descriptors.add(name + " version " + ByteBuffer.wrap(Files.readAllBytes(file)).getInt());
            }
        }
        assertThat(descriptors).isNotEmpty()
                               .allMatch(d -> d.matches(Pattern.quote(hostId) + "-[0-9]+-1\\.hints version 1"),
                                         "named and started as version 1");
    }

    /** Waits for the replica to hold the rows, and for the instance to have no hints left for it. */
    private static void awaitHintsDelivered(IInvokableInstance instance, IInvokableInstance replica, int rows)
    throws InterruptedException
    {
        ClusterUtils.awaitRingStatus(instance, replica, "Up");
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(3);
        Object[][] count = null;
        while (System.nanoTime() < deadline)
        {
            count = replica.executeInternal(withKeyspace("SELECT count(*) FROM %s.h"));
            if ((long) count[0][0] == rows)
                break;
            Thread.sleep(1000);
        }
        assertThat(count).isDeepEqualTo(new Object[][]{ { (long) rows } });
        long pending = 1;
        while (System.nanoTime() < deadline && pending > 0)
        {
            pending = instance.callOnInstance(() -> (long) HintsService.instance.getPendingHintsInfo().size());
            if (pending > 0)
                Thread.sleep(1000);
        }
        assertThat(pending).as("targets with hints pending").isZero();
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
        List<String> files = new ArrayList<>();
        for (String file : allDataFiles(instance))
            if (file.startsWith(KEYSPACE + '/'))
                files.add(Path.of(file).getFileName().toString());
        return files;
    }
}
