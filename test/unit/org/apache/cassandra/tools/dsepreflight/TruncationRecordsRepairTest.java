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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.nodes.Dse6TruncationRecords;
import org.apache.cassandra.nodes.NodesPersistence;
import org.apache.cassandra.nodes.TruncationRecord;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code dsepreflight --truncation-records} on a DSE 6.9.26 node that ran HCD 2.0: the records of {@code system.local}
 * that DSE's {@code nodes/local} lacks, or holds at an earlier time or commit log position, are merged into it (an
 * entry keeps the later time and the later position of the two), the other keys of the file stay; the refusals; and
 * the blocking finding of the inspection of such a node until the copy.
 */
@RunWith(BMUnitRunner.class)
public class TruncationRecordsRepairTest
{
    private static final UUID TABLE = UUID.fromString("f20a4b50-f655-11f1-b426-398594d9b8e2");
    private static final UUID OTHER_TABLE = UUID.fromString("f0db1a20-f655-11f1-b426-398594d9b8e2");
    private static final TruncationRecord RECORD = new TruncationRecord(new CommitLogPosition(1790300000000L, 42),
                                                                        1790300000123L);
    private static final TruncationRecord LATER = new TruncationRecord(new CommitLogPosition(1790300000500L, 7),
                                                                       1790300000999L);

    private static final Predicate<InetSocketAddress> PROBE = TruncationRecordsRepair.listening;

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    /** No node runs here: the tool's probe of the node's ports is replaced. */
    @Before
    public void nothingListens()
    {
        TruncationRecordsRepair.listening = address -> false;
    }

    @After
    public void restoreTheProbe()
    {
        TruncationRecordsRepair.listening = PROBE;
    }

    @BeforeClass
    public static void initialise()
    {
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, "bb"))
        {
            DatabaseDescriptor.clientInitialization();
        }
    }

    private static final class Run
    {
        final int exitCode;
        final String out;
        final String err;

        Run(int exitCode, String out, String err)
        {
            this.exitCode = exitCode;
            this.out = out;
            this.err = err;
        }
    }

    private static Run run(DseNodeFixture node, String... extra)
    {
        List<String> args = new ArrayList<>(Arrays.asList(node.args()));
        args.add("--truncation-records");
        args.addAll(Arrays.asList(extra));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream outStream = new PrintStream(out, true, StandardCharsets.UTF_8);
             PrintStream errStream = new PrintStream(err, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(args.toArray(new String[0]), outStream, errStream);
        }
        return new Run(exitCode, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    private DseNodeFixture node() throws IOException
    {
        return DseNodeFixture.createDse6926(temporaryFolder.newFolder().toPath());
    }

    private static Path nodes(DseNodeFixture node)
    {
        return node.metadata.resolve("nodes");
    }

    private static UUID hostId(DseNodeFixture node)
    {
        return NodesEntry.readLocal(nodes(node)).hostId;
    }

    private static Map<UUID, ByteBuffer> blobs(Object... tablesAndRecords)
    {
        Map<UUID, ByteBuffer> blobs = new HashMap<>();
        for (int i = 0; i < tablesAndRecords.length; i += 2)
            blobs.put((UUID) tablesAndRecords[i],
                      NodesPersistence.serializeTruncationRecord((TruncationRecord) tablesAndRecords[i + 1]));
        return blobs;
    }

    @Test
    public void theRecordsNodesLocalLacksAreCopiedAndNothingElseChanges() throws IOException
    {
        DseNodeFixture node = node();
        Path local = nodes(node).resolve("local");
        NodesEntry before = NodesEntry.readLocal(nodes(node));
        Map<UUID, TruncationRecord> dseRecords = Dse6TruncationRecords.read(local);
        assertThat(dseRecords).doesNotContainKeys(TABLE, OTHER_TABLE);
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD, OTHER_TABLE, LATER));

        Run run = run(node);
        assertThat(run.exitCode).as(run.err).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(run.out).contains("Truncation records: 2 in system.local, " + dseRecords.size() + " in " + local)
                           .contains("Copied 2 record(s) into " + local + ':')
                           .contains("  table id " + TABLE + ", truncated at ");
        Map<UUID, TruncationRecord> after = Dse6TruncationRecords.read(local);
        assertThat(after).containsEntry(TABLE, RECORD).containsEntry(OTHER_TABLE, LATER);
        dseRecords.forEach((table, record) -> assertThat(after).containsEntry(table, record));
        NodesEntry entry = NodesEntry.readLocal(nodes(node));
        assertThat(entry.hostId).isEqualTo(before.hostId);
        assertThat(entry.clusterName).isEqualTo(before.clusterName);
        assertThat(entry.dseVersion).isEqualTo(before.dseVersion);
        assertThat(nodes(node).resolve("local.txn")).doesNotExist();

        // again: nothing to copy, the file is not written
        long modified = Files.getLastModifiedTime(local).toMillis();
        run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(run.out).contains("Nothing to copy: " + local + " holds every record of system.local");
        assertThat(Files.getLastModifiedTime(local).toMillis()).isEqualTo(modified);
    }

    /**
     * The sync of the directory fails after the rename of the new {@code nodes/local}: the copy fails, and so does the
     * run again, which finds every record in the file but still syncs the directory.
     */
    @Test
    @BMRule(name = "the sync of the nodes directory fails",
            targetClass = "org.apache.cassandra.nodes.Dse6TruncationRecords",
            targetMethod = "syncDirectory(java.nio.file.Path)",
            targetLocation = "AT ENTRY",
            action = "throw new org.apache.cassandra.io.FSWriteError(new java.io.IOException(\"fsync failed\"))")
    public void aFailedDirectorySyncFailsTheCopyAndTheRunAgain() throws IOException
    {
        DseNodeFixture node = node();
        Path local = nodes(node).resolve("local");
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));

        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).startsWith("the truncation records were not copied: ").contains("fsync failed");
        assertThat(Dse6TruncationRecords.read(local)).containsEntry(TABLE, RECORD);

        run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).startsWith("the truncation records were not copied: ").contains("fsync failed");
        assertThat(run.out).doesNotContain("Nothing to copy");
    }

    @Test
    public void aLaterRecordOfDseIsKept() throws IOException
    {
        DseNodeFixture node = node();
        Path local = nodes(node).resolve("local");
        assertThat(Dse6TruncationRecords.write(nodes(node), Map.of(TABLE, LATER))).isTrue();
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));
        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(run.out).contains("Nothing to copy");
        assertThat(Dse6TruncationRecords.read(local)).containsEntry(TABLE, LATER);
    }

    /** A record of system.local at an earlier time but a later position than DSE's moves the position only. */
    @Test
    public void anEarlierTimeAtALaterPositionKeepsBoth() throws IOException
    {
        DseNodeFixture node = node();
        Path local = nodes(node).resolve("local");
        assertThat(Dse6TruncationRecords.write(nodes(node), Map.of(TABLE, LATER))).isTrue();
        TruncationRecord clockBack = new TruncationRecord(new CommitLogPosition(1790300000500L, 9), 1790300000500L);
        node.writeSystemLocal(hostId(node), blobs(TABLE, clockBack));
        Run run = run(node);
        assertThat(run.exitCode).as(run.err).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(run.out).contains("Copied 1 record(s) into " + local);
        assertThat(Dse6TruncationRecords.read(local))
        .containsEntry(TABLE, new TruncationRecord(new CommitLogPosition(1790300000500L, 9), LATER.truncatedAt));
    }

    /** system.local without its live row of key 'local' (a data directory left out): refused, and blocking. */
    @Test
    public void aSystemLocalWithoutItsLocalRowIsRefused() throws IOException
    {
        DseNodeFixture node = node();
        byte[] before = Files.readAllBytes(nodes(node).resolve("local"));
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));
        node.deletePartitions("system", "local", List.of("key"), List.of(), "local");
        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).startsWith("the truncation records were not copied: the system.local sstables of ")
                           .contains(" hold no live row of key 'local'");
        assertThat(Files.readAllBytes(nodes(node).resolve("local"))).isEqualTo(before);
        Files.write(nodes(node).resolve(".imported-by-hcd"),
                    "local=absent\npeers=absent\n".getBytes(StandardCharsets.UTF_8));
        Path json = temporaryFolder.getRoot().toPath().resolve("report-" + UUID.randomUUID() + ".json");
        DsePreflightTest.Run inspection = DsePreflightTest.run(json, node.args());
        assertThat(inspection.messages("TRUNCATION_RECORDS"))
        .startsWith("cannot compare the truncation records of system.local and nodes/local: the system.local " +
                    "sstables of ");
        assertThat(inspection.findings("TRUNCATION_RECORDS")).allMatch(f -> f.severity == Finding.Severity.BLOCKING);
    }

    /** The inspection of a node that ran HCD 2.0 without a system.local directory blocks. */
    @Test
    public void theInspectionWithoutSystemLocalBlocks() throws IOException
    {
        DseNodeFixture node = node();
        Files.write(nodes(node).resolve(".imported-by-hcd"),
                    "local=absent\npeers=absent\n".getBytes(StandardCharsets.UTF_8));
        Path json = temporaryFolder.getRoot().toPath().resolve("report-" + UUID.randomUUID() + ".json");
        DsePreflightTest.Run inspection = DsePreflightTest.run(json, node.args());
        assertThat(inspection.messages("TRUNCATION_RECORDS"))
        .startsWith("cannot compare the truncation records of system.local and nodes/local: no directory of " +
                    "system.local in ");
        assertThat(inspection.findings("TRUNCATION_RECORDS")).allMatch(f -> f.severity == Finding.Severity.BLOCKING);
    }

    @Test
    public void filesOfAnotherNodeAreRefused() throws IOException
    {
        DseNodeFixture node = node();
        Path local = nodes(node).resolve("local");
        byte[] before = Files.readAllBytes(local);
        UUID other = UUID.randomUUID();
        node.writeSystemLocal(other, blobs(TABLE, RECORD));
        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).isEqualTo("the truncation records were not copied: system.local holds host id " + other +
                                      " and " + local + ' ' + hostId(node) + ": the files of two nodes\n");
        assertThat(Files.readAllBytes(local)).isEqualTo(before);
    }

    /** A write DSE did not finish is completed as DSE does at its start, local.old winning, then the copy runs. */
    @Test
    public void aWriteDseLeftIsCompletedFirst() throws IOException
    {
        DseNodeFixture node = node();
        Path local = nodes(node).resolve("local");
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));
        Files.copy(local, nodes(node).resolve("local.old"));
        Files.write(local, new byte[]{ 1, 2, 3 }); // the half-written new file DSE left
        Files.write(nodes(node).resolve("local.txn"), new byte[]{ 4 });

        Run run = run(node);
        assertThat(run.exitCode).as(run.err).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(run.out).startsWith("An interrupted write of DSE left " + nodes(node).resolve("local.old") +
                                       ": put back in place of " + local + ", " + nodes(node).resolve("local.txn") +
                                       " deleted, as DSE does at its start\n")
                           .contains("Copied 1 record(s) into " + local);
        assertThat(nodes(node).resolve("local.old")).doesNotExist();
        assertThat(nodes(node).resolve("local.txn")).doesNotExist();
        assertThat(Dse6TruncationRecords.read(local)).containsEntry(TABLE, RECORD);
        assertThat(NodesEntry.readLocal(nodes(node)).hostId).isNotNull();
    }

    /** The owner, group and permissions of DSE's file stay. */
    @Test
    public void theFileKeepsItsOwnerAndPermissions() throws IOException
    {
        DseNodeFixture node = node();
        Path local = nodes(node).resolve("local");
        Set<PosixFilePermission> mode = PosixFilePermissions.fromString("rw-------");
        Files.setPosixFilePermissions(local, mode);
        PosixFileAttributes before = Files.readAttributes(local, PosixFileAttributes.class);
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));
        assertThat(run(node).exitCode).isEqualTo(DsePreflight.EXIT_READY);
        PosixFileAttributes after = Files.readAttributes(local, PosixFileAttributes.class);
        assertThat(after.permissions()).isEqualTo(mode);
        assertThat(after.owner()).isEqualTo(before.owner());
        assertThat(after.group()).isEqualTo(before.group());
    }

    /** A node that listens on a port of its cassandra.yaml runs: nothing is copied. */
    @Test
    public void aRunningNodeIsRefused() throws IOException
    {
        DseNodeFixture node = node();
        Path local = nodes(node).resolve("local");
        byte[] before = Files.readAllBytes(local);
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));
        TruncationRecordsRepair.listening = address -> address.getPort() == 9042;
        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).startsWith("the truncation records were not copied: ")
                           .contains(":9042 accepts connections, so HCD 2.0 or DSE runs on this node: stop it first");
        assertThat(Files.readAllBytes(local)).isEqualTo(before);
    }

    /** The addresses probed come from cassandra.yaml; the probe finds a socket that listens there. */
    @Test
    public void theNodePortsOfCassandraYamlAreProbed() throws IOException
    {
        Map<String, Object> yaml = new HashMap<>();
        yaml.put("listen_address", "127.0.0.5");
        yaml.put("storage_port", 7100);
        yaml.put("rpc_address", "0.0.0.0");
        yaml.put("native_transport_port", "9142");
        InetAddress loopback = InetAddress.getLoopbackAddress();
        assertThat(TruncationRecordsRepair.nodeAddresses(yaml))
        .containsExactly(new InetSocketAddress("127.0.0.5", 7100), new InetSocketAddress(loopback, 9142));
        yaml.put("native_transport_address", "127.0.0.6");
        assertThat(TruncationRecordsRepair.nodeAddresses(yaml))
        .containsExactly(new InetSocketAddress("127.0.0.5", 7100), new InetSocketAddress("127.0.0.6", 9142));

        TruncationRecordsRepair.listening = PROBE;
        try (ServerSocket socket = new ServerSocket(0, 1, loopback))
        {
            yaml.put("native_transport_address", loopback.getHostAddress());
            yaml.put("native_transport_port", socket.getLocalPort());
            assertThat(TruncationRecordsRepair.running(yaml))
            .isEqualTo(new InetSocketAddress(loopback, socket.getLocalPort()));
        }
    }

    /** Commit log segments of HCD 2.0 left: the copy runs and notes that it does not read them. */
    @Test
    public void segmentsOfHcdAreNoted() throws IOException
    {
        DseNodeFixture node = node();
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));
        Files.write(node.commitLog.resolve("CommitLog-6-1790300000000.log"), new byte[0]);
        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(run.out).contains("Note: " + node.commitLog + " holds 1 commit log segment(s) of HCD 2.0, which " +
                                     "this copy does not read: a TRUNCATE HCD 2.0 had not acknowledged when it " +
                                     "stopped may be only there; run such a TRUNCATE again on DSE after the rollback");
    }

    /** An sstable of system.local that cannot be read: nothing copied, and the inspection cannot compare. */
    @Test
    public void anUnreadableSystemLocalIsReported() throws IOException
    {
        DseNodeFixture node = node();
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));
        Path table = node.data.resolve("system").resolve("local-7ad54392bcdd35a684174e047860b377");
        try (Stream<Path> files = Files.list(table))
        {
            for (Path file : files.filter(f -> f.getFileName().toString().endsWith("-Data.db"))
                                  .collect(Collectors.toList()))
                Files.write(file, new byte[]{ 0, 1, 2, 3 });
        }
        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).startsWith("the truncation records were not copied: ");

        Files.write(nodes(node).resolve(".imported-by-hcd"),
                    "local=absent\npeers=absent\n".getBytes(StandardCharsets.UTF_8));
        Path json = temporaryFolder.getRoot().toPath().resolve("report-" + UUID.randomUUID() + ".json");
        assertThat(DsePreflightTest.run(json, node.args()).messages("TRUNCATION_RECORDS"))
        .startsWith("cannot compare the truncation records of system.local and nodes/local: ");
    }

    /** Without the host id of system.local the files cannot be told to be of one node: nothing copied. */
    @Test
    public void aSystemLocalWithoutHostIdIsRefused() throws IOException
    {
        DseNodeFixture node = node();
        node.writeSystemLocal(null, blobs(TABLE, RECORD));
        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).startsWith("the truncation records were not copied: system.local holds no host id");
    }

    /** A DSE 5.1 node is refused: the mode is for nodes rolled back to DSE 6. */
    @Test
    public void aDse51NodeIsRefused() throws IOException
    {
        Dse51NodeFixture node = Dse51NodeFixture.create(temporaryFolder.newFolder().toPath());
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream outStream = new PrintStream(out, true, StandardCharsets.UTF_8);
             PrintStream errStream = new PrintStream(err, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(node.args("--truncation-records"), outStream, errStream);
        }
        assertThat(exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(err.toString(StandardCharsets.UTF_8))
        .isEqualTo("--truncation-records applies to nodes rolled back to DSE 6 only, and this node is inspected as " +
                   "a DSE 5.1 node\n");
    }

    @Test
    public void withoutSystemLocalOrNodesLocalNothingIsCopied() throws IOException
    {
        DseNodeFixture node = node();
        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).startsWith("the truncation records were not copied: no directory of system.local in ");

        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));
        Files.delete(nodes(node).resolve("local"));
        run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).isEqualTo("the truncation records were not copied: no " + nodes(node).resolve("local") +
                                      '\n');
    }

    @Test
    public void optionsOfOtherModesAreRefused() throws IOException
    {
        DseNodeFixture node = node();
        Run run = run(node, "--json", temporaryFolder.newFile().toString());
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).startsWith("--json does not apply to --truncation-records");
        run = run(node, "--paxos-rollback");
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).startsWith("--truncation-records does not apply to --paxos-rollback");
        run = run(node, "--rollback-check");
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        // the rollback check refuses the first option it does not take: --dse-yaml of the node's arguments
        assertThat(run.err).startsWith("--dse-yaml does not apply to --rollback-check");
    }

    @Test
    public void theInspectionOfANodeThatRanHcdBlocksUntilTheCopy() throws IOException
    {
        DseNodeFixture node = node();
        Files.write(nodes(node).resolve(".imported-by-hcd"),
                    "local=absent\npeers=absent\n".getBytes(StandardCharsets.UTF_8));
        node.writeSystemLocal(hostId(node), blobs(TABLE, RECORD));
        Path json = temporaryFolder.getRoot().toPath().resolve("report-" + UUID.randomUUID() + ".json");
        DsePreflightTest.Run inspection = DsePreflightTest.run(json, node.args());
        assertThat(inspection.messages("TRUNCATION_RECORDS"))
        .isEqualTo("truncation records of system.local that nodes/local lacks, by table id: " + TABLE +
                   "; with the node stopped, dsepreflight --truncation-records copies them");
        assertThat(inspection.findings("TRUNCATION_RECORDS")).allMatch(f -> f.severity == Finding.Severity.BLOCKING);

        assertThat(run(node).exitCode).isEqualTo(DsePreflight.EXIT_READY);
        json = temporaryFolder.getRoot().toPath().resolve("report-" + UUID.randomUUID() + ".json");
        assertThat(DsePreflightTest.run(json, node.args()).findings("TRUNCATION_RECORDS")).isEmpty();
    }
}
