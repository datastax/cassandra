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

package org.apache.cassandra.distributed.test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.tools.dsepreflight.DsePreflight;

import static org.apache.cassandra.config.CassandraRelevantProperties.PAXOS_USE_SELF_EXECUTION;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PROPOSE_REQ;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.fail;

/**
 * The reads {@code dsepreflight --paxos-rollback} lists, run against Paxos v1 around a rollback emulated by putting
 * back the {@code system.paxos} sstables of the {@code pre-hcd} snapshot of a stopped node: the tool runs on the
 * stopped node, its reads before DSE starts run through another node, the snapshot is restored, the node starts and its
 * reads after the start run through it. A serial read through a quorum that includes the rolled-back node then returns
 * the last value acknowledged.
 */
@Category(SlowDseUpgradeTests.class)
public class PaxosRollbackReadsTest extends TestBaseImpl
{
    private static final String TAG = "pre-hcd-1";

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        PAXOS_USE_SELF_EXECUTION.setBoolean(false);
        TestBaseImpl.beforeClass();
    }

    private static Cluster cluster(int nodes) throws IOException
    {
        Cluster cluster = init(Cluster.build(nodes)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("paxos_variant", "v1")
                                                        .set("write_request_timeout", "1000ms")
                                                        .set("cas_contention_timeout", "1000ms")
                                                        .set("request_timeout", "1000ms"))
                                      .withoutVNodes()
                                      .start(), nodes);
        cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".t (k int PRIMARY KEY, v int)");
        return cluster;
    }

    /**
     * Node 1 rolled back once, replication factor 3: a value nodes 1 and 2 accepted that is committed on neither node 2
     * nor node 3 (k = 1), a proposal of the snapshot that a later commit superseded (k = 2), and a commit of nodes 1
     * and 3 while node 2, down, held an older proposal (k = 3).
     */
    @Test
    public void testOneRollback() throws Throwable
    {
        try (Cluster cluster = cluster(3))
        {
            for (int k = 1; k <= 3; k++)
                assertRows(cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".t (k, v) VALUES (?, 0) " +
                                                          "IF NOT EXISTS", ConsistencyLevel.QUORUM, k), row(true));
            dropped(cluster, () -> cluster.filters().verbs(PAXOS_PROPOSE_REQ.id).from(1).to(2, 3).drop(),
                    1, "UPDATE " + KEYSPACE + ".t SET v = 1 WHERE k = 2 IF v = 0");
            snapshot(cluster.get(1));

            dropped(cluster, () -> {
                cluster.filters().verbs(PAXOS_PROPOSE_REQ.id).from(1).to(3).drop();
                cluster.filters().verbs(PAXOS_COMMIT_REQ.id).from(1).to(2, 3).drop();
            }, 1, "UPDATE " + KEYSPACE + ".t SET v = 1 WHERE k = 1 IF v = 0");
            cluster.filters().verbs(PAXOS_PREPARE_REQ.id).from(2).to(1).drop();
            assertRows(cluster.coordinator(2).execute("UPDATE " + KEYSPACE + ".t SET v = 2 WHERE k = 2 IF v = 0",
                                                      ConsistencyLevel.QUORUM), row(true));
            cluster.filters().reset();
            dropped(cluster, () -> cluster.filters().verbs(PAXOS_PROPOSE_REQ.id).from(2).to(1, 3).drop(),
                    2, "UPDATE " + KEYSPACE + ".t SET v = 5 WHERE k = 3 IF v = 0");
            cluster.get(2).shutdown().get();
            assertRows(cluster.coordinator(1).execute("UPDATE " + KEYSPACE + ".t SET v = 3 WHERE k = 3 IF v = 0",
                                                      ConsistencyLevel.QUORUM), row(true));
            cluster.get(2).startup();

            rollBack(cluster, 1, 2);

            assertThat(serialRead(cluster, 1, 1, 2)).isEqualTo(1);
            assertThat(serialRead(cluster, 1, 2, 2)).isEqualTo(2);
            assertThat(serialRead(cluster, 1, 3, 3)).isEqualTo(3);
        }
    }

    /**
     * Node 1 rolled back with a proposal of the snapshot that only it accepted; while it is down a commit on nodes 2
     * and 3; then node 2 rolled back, whose snapshot predates that commit.
     */
    @Test
    public void testSecondRollback() throws Throwable
    {
        try (Cluster cluster = cluster(3))
        {
            assertRows(cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".t (k, v) VALUES (1, 0) " +
                                                      "IF NOT EXISTS", ConsistencyLevel.QUORUM), row(true));
            dropped(cluster, () -> cluster.filters().verbs(PAXOS_PROPOSE_REQ.id).from(1).to(2, 3).drop(),
                    1, "UPDATE " + KEYSPACE + ".t SET v = 1 WHERE k = 1 IF v = 0");
            snapshot(cluster.get(1));
            snapshot(cluster.get(2));

            stopAndRunTool(cluster, 1, 2);
            assertRows(cluster.coordinator(2).execute("UPDATE " + KEYSPACE + ".t SET v = 3 WHERE k = 1 IF v = 0",
                                                      ConsistencyLevel.QUORUM), row(true));
            restoreAndStart(cluster, 1);

            rollBack(cluster, 2, 3);

            assertThat(serialRead(cluster, 1, 1, 3)).isEqualTo(3);
        }
    }

    /**
     * Replication factor 2: node 1 rolled back with a proposal of the snapshot that a later commit completed and
     * superseded, then node 2, with no other round on the partition in between.
     */
    @Test
    public void testReplicationFactor2() throws Throwable
    {
        try (Cluster cluster = cluster(2))
        {
            dropped(cluster, () -> cluster.filters().verbs(PAXOS_PROPOSE_REQ.id).from(1).to(2).drop(),
                    1, "INSERT INTO " + KEYSPACE + ".t (k, v) VALUES (1, 1) IF NOT EXISTS");
            snapshot(cluster.get(1));
            snapshot(cluster.get(2));
            assertRows(cluster.coordinator(2).execute("UPDATE " + KEYSPACE + ".t SET v = 2 WHERE k = 1 IF EXISTS",
                                                      ConsistencyLevel.QUORUM), row(true));

            rollBack(cluster, 1, 2);
            rollBack(cluster, 2, 1);

            assertThat(cluster.coordinator(2).execute("SELECT v FROM " + KEYSPACE + ".t WHERE k = 1",
                                                      ConsistencyLevel.SERIAL)[0][0]).isEqualTo(2);
        }
    }

    /**
     * Runs {@code statement} through {@code coordinator} with the filters {@code drop} adds, expecting it to time out;
     * then resets the filters.
     */
    private static void dropped(Cluster cluster, Runnable drop, int coordinator, String statement)
    {
        drop.run();
        try
        {
            cluster.coordinator(coordinator).execute(statement, ConsistencyLevel.QUORUM);
            fail("expected a timeout: " + statement);
        }
        catch (Throwable t)
        {
            if (!t.getClass().getSimpleName().contains("Timeout"))
                throw t;
        }
        finally
        {
            cluster.filters().reset();
        }
    }

    /** Takes the {@code pre-hcd} snapshot of {@code system.paxos} and of the schema tables, as the upgrade does. */
    private static void snapshot(IInvokableInstance node)
    {
        node.runOnInstance(() -> {
            Keyspace.open("system").getColumnFamilyStore("paxos").snapshot(TAG);
            for (ColumnFamilyStore table : Keyspace.open("system_schema").getColumnFamilyStores())
                table.snapshot(TAG);
        });
    }

    /** Rolls back {@code node}: {@link #stopAndRunTool}, then {@link #restoreAndStart}. */
    private void rollBack(Cluster cluster, int node, int other) throws Throwable
    {
        stopAndRunTool(cluster, node, other);
        restoreAndStart(cluster, node);
    }

    /**
     * Stops {@code node}, runs the tool on it, and runs the reads it lists before DSE starts through {@code other};
     * keeps the file of the reads after the start for {@link #restoreAndStart}.
     */
    private void stopAndRunTool(Cluster cluster, int node, int other) throws Throwable
    {
        IInvokableInstance instance = cluster.get(node);
        instance.nodetoolResult("flush").asserts().success();
        instance.shutdown().get();
        Path cql = temporaryFolder.getRoot().toPath().resolve("node" + node + ".cql");
        // the nodes files of this software are not DSE's: the data center and the serial consistency are given
        List<String> args = new ArrayList<>(List.of("--paxos-rollback", "--snapshot", TAG, "--cql", cql.toString(),
                                                    "--metadata-dir", instance.config().getString("metadata_directory"),
                                                    "--dc", instance.config().localDatacenter(),
                                                    "--serial-consistency", "*=SERIAL"));
        for (String directory : (String[]) instance.config().get("data_file_directories"))
            args.addAll(List.of("--data-dir", directory));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream print = new PrintStream(out, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(args.toArray(new String[0]), print, print);
        }
        assertThat(exitCode).as(out.toString(StandardCharsets.UTF_8)).isEqualTo(DsePreflight.EXIT_READY);
        runReads(cluster, other, cql);
        runReads(cluster, other, cql.resolveSibling("node" + node + "-local-serial.cql"));
    }

    /**
     * Puts back the {@code system.paxos} sstables of the snapshot on stopped {@code node} and removes its commit log,
     * as the rollback does, then starts it and runs the reads after the start through it.
     */
    private void restoreAndStart(Cluster cluster, int node) throws Throwable
    {
        IInvokableInstance instance = cluster.get(node);
        try (Stream<Path> segments = Files.list(Paths.get(instance.config().getString("commitlog_directory"))))
        {
            for (Path segment : (Iterable<Path>) segments::iterator)
                Files.delete(segment);
        }
        Path quarantine = temporaryFolder.newFolder().toPath();
        for (String directory : (String[]) instance.config().get("data_file_directories"))
        {
            try (Stream<Path> tables = Files.list(Paths.get(directory, "system")))
            {
                for (Path table : (Iterable<Path>) tables::iterator)
                {
                    if (!table.getFileName().toString().startsWith("paxos-"))
                        continue;
                    try (Stream<Path> files = Files.list(table))
                    {
                        for (Path file : (Iterable<Path>) files::iterator)
                            if (Files.isRegularFile(file))
                                Files.move(file, quarantine.resolve(file.getFileName()));
                    }
                    Path snapshot = table.resolve("snapshots").resolve(TAG);
                    if (!Files.isDirectory(snapshot))
                        continue;
                    try (Stream<Path> files = Files.list(snapshot))
                    {
                        for (Path file : (Iterable<Path>) files::iterator)
                            if (Files.isRegularFile(file) && !file.getFileName().toString().equals("manifest.json") &&
                                !file.getFileName().toString().equals("schema.cql"))
                                Files.copy(file, table.resolve(file.getFileName()));
                    }
                }
            }
        }
        instance.startup();
        runReads(cluster, node, temporaryFolder.getRoot().toPath().resolve("node" + node + "-after-start.cql"));
    }

    /** Runs the reads of a cqlsh file the tool wrote through {@code coordinator}, at the consistency the file sets. */
    private static void runReads(Cluster cluster, int coordinator, Path file) throws IOException
    {
        ConsistencyLevel consistency = null;
        for (String line : Files.readAllLines(file))
        {
            if (line.startsWith("CONSISTENCY "))
                consistency = ConsistencyLevel.valueOf(line.substring("CONSISTENCY ".length(), line.length() - 1));
            else if (line.startsWith("SELECT "))
                cluster.coordinator(coordinator).execute(line, consistency);
        }
    }

    /**
     * {@code v} of partition {@code k} by a serial read through {@code coordinator} whose prepare skips
     * {@code skipped}.
     */
    private static Object serialRead(Cluster cluster, int coordinator, int k, int skipped)
    {
        IMessageFilters.Filter filter = cluster.filters().verbs(PAXOS_PREPARE_REQ.id).from(coordinator).to(skipped)
                                               .drop();
        try
        {
            return cluster.coordinator(coordinator).execute("SELECT v FROM " + KEYSPACE + ".t WHERE k = ?",
                                                            ConsistencyLevel.SERIAL, k)[0][0];
        }
        finally
        {
            filter.off();
        }
    }
}
