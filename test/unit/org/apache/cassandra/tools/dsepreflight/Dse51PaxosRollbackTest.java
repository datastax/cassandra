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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.ObjectReader;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Paxos rollback mode ({@code --paxos-rollback}) on a node to roll back to DSE 5.1: node 1 of the DSE 5.1.51
 * fixtures, with a {@code pre-hcd-*} snapshot of {@code system}, {@code system_schema} and DSE 5.1.51's
 * {@code system.paxos} sstable, which holds committed rounds only. The open rounds are written here as big {@code me}
 * sstables: in the snapshot, proposals DSE 5.1 left at messaging version 11 and 10, in the data directory proposals of
 * HCD 2.0 at {@link MessagingService#VERSION_40}, the version it stores in {@code DSE_5_1} mode.
 */
public class Dse51PaxosRollbackTest
{
    static final String TAG = "pre-hcd-20261107T100000Z";
    private static final TableId PAXOS_ID = TableId.fromString("b7b7f0c2-fd0a-3410-8c05-3ef614bb7c2d");
    /** The offset between the epochs of time UUIDs (1582-10-15) and of Unix, in 100 ns units. */
    private static final long UUID_EPOCH_OFFSET = 0x01b21dd213814000L;
    private static final int TTL = (int) TimeUnit.DAYS.toSeconds(10);
    private static final UUID LWT = Dse51Fixtures.LWT_TABLE_ID;
    private static final ObjectReader REPORT_READER = JsonUtils.JSON_OBJECT_MAPPER.readerFor(PaxosRollbackReport.class);

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private int generation = 800000;
    private final long base = timeUuidTimestamp(FBUtilities.timestampMicros() - TimeUnit.HOURS.toMicros(1));

    @BeforeClass
    public static void initialise()
    {
        // the sstables written here are big me, as a client in the DSE 5.1 mode writes them
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CLIENT_STORAGE_COMPATIBILITY_MODE, "DSE_5_1"))
        {
            DatabaseDescriptor.clientInitialization();
        }
        assertThat(BigFormat.getInstance().getLatestVersion().version)
        .isEqualTo(DseCompatibilityConfig.DSE_51_BIG_VERSION);
    }

    /** One run of the tool. */
    private static final class Run
    {
        final int exitCode;
        final String out;
        final String err;
        final PaxosRollbackReport report;

        Run(int exitCode, String out, String err, PaxosRollbackReport report)
        {
            this.exitCode = exitCode;
            this.out = out;
            this.err = err;
            this.report = report;
        }

        PaxosRollbackReport.ListedRow open(ByteBuffer rowKey)
        {
            String hex = ByteBufferUtil.bytesToHex(rowKey);
            PaxosRollbackReport.Partition partition =
                report.partitions.stream()
                                 .filter(p -> p.cfId.equals(LWT.toString()) && p.rowKey.equals(hex))
                                 .findFirst()
                                 .orElseThrow(() -> new AssertionError("no partition 0x" + hex + " in\n" + out));
            assertThat(partition.rowsListed).hasSize(1);
            return partition.rowsListed.get(0);
        }
    }

    private Run run(Dse51NodeFixture node, String... extra) throws IOException
    {
        return run(node.args("--paxos-rollback"), extra);
    }

    private Run run(String[] nodeArgs, String... extra) throws IOException
    {
        Path json = temporaryFolder.getRoot().toPath().resolve("paxos-" + UUID.randomUUID() + ".json");
        List<String> args = new ArrayList<>(Arrays.asList(nodeArgs));
        args.add("--json");
        args.add(json.toString());
        args.addAll(Arrays.asList(extra));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream outStream = new PrintStream(out, true, StandardCharsets.UTF_8);
             PrintStream errStream = new PrintStream(err, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(args.toArray(new String[0]), outStream, errStream);
        }
        String output = out.toString(StandardCharsets.UTF_8);
        String error = err.toString(StandardCharsets.UTF_8);
        DsePreflightTest.assertNoPlanDecisionIds(output, error);
        if (!Files.exists(json))
            return new Run(exitCode, output, error, null);
        byte[] report = Files.readAllBytes(json);
        DsePreflightTest.assertNoPlanDecisionIds(new String(report, StandardCharsets.UTF_8));
        return new Run(exitCode, output, error, REPORT_READER.readValue(report));
    }

    // ---- the node ----

    /**
     * Node 1 with the snapshot of its system tables, of system_schema and of DSE 5.1.51's system.paxos sstable, a data
     * directory of system.paxos without sstables, and a system.local sstable HCD 2.0 wrote after the snapshot.
     */
    private Dse51NodeFixture node() throws IOException
    {
        Dse51NodeFixture node = Dse51NodeFixture.create(temporaryFolder.newFolder().toPath().toRealPath());
        Path paxos = node.data.resolve("system").resolve(DseFixtures.dse51().paxosSSTableDirectory().getFileName());
        Files.createDirectories(paxos);
        Path snapshot = Files.createDirectories(paxosSnapshot(node));
        try (Stream<Path> files = Files.list(DseFixtures.dse51().paxosSSTableDirectory()))
        {
            for (Path file : (Iterable<Path>) files::iterator)
                Files.copy(file, snapshot.resolve(file.getFileName()));
        }
        for (String keyspace : List.of("system", "system_schema"))
            snapshotKeyspace(node.data.resolve(keyspace), TAG);
        node.writeRows("system", "local", List.of("key"), List.of(),
                       DseNodeFixture.row("local").with("data_center", "Cassandra"));
        return node;
    }

    /** Copies the sstables of the tables of a keyspace directory into their snapshot {@code tag}. */
    static void snapshotKeyspace(Path keyspace, String tag) throws IOException
    {
        try (Stream<Path> tables = Files.list(keyspace))
        {
            for (Path table : (Iterable<Path>) tables::iterator)
            {
                Path snapshot = Files.createDirectories(table.resolve("snapshots").resolve(tag));
                try (Stream<Path> files = Files.list(table))
                {
                    for (Path file : (Iterable<Path>) files::iterator)
                        if (Files.isRegularFile(file))
                            Files.copy(file, snapshot.resolve(file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }

    private static Path paxosDirectory(Dse51NodeFixture node) throws IOException
    {
        return node.data.resolve("system").resolve(DseFixtures.dse51().paxosSSTableDirectory().getFileName());
    }

    private static Path paxosSnapshot(Dse51NodeFixture node) throws IOException
    {
        return paxosDirectory(node).resolve("snapshots").resolve(TAG);
    }

    // ---- system.paxos rows ----

    /** system.paxos as HCD 2.0 has it ({@code in_progress_read_ballot} included) or as DSE 5.1 has it. */
    private static TableMetadata paxosMetadata(boolean hcd)
    {
        TableMetadata.Builder builder = TableMetadata.builder("system", "paxos", PAXOS_ID)
                                                     .partitioner(Murmur3Partitioner.instance)
                                                     .addPartitionKeyColumn("row_key", BytesType.instance)
                                                     .addClusteringColumn("cf_id", UUIDType.instance)
                                                     .addRegularColumn("in_progress_ballot", TimeUUIDType.instance);
        if (hcd)
            builder.addRegularColumn("in_progress_read_ballot", TimeUUIDType.instance);
        return builder.addRegularColumn("most_recent_commit", BytesType.instance)
                      .addRegularColumn("most_recent_commit_at", TimeUUIDType.instance)
                      .addRegularColumn("most_recent_commit_version", Int32Type.instance)
                      .addRegularColumn("proposal", BytesType.instance)
                      .addRegularColumn("proposal_ballot", TimeUUIDType.instance)
                      .addRegularColumn("proposal_version", Int32Type.instance)
                      .build();
    }

    private static long timeUuidTimestamp(long unixMicros)
    {
        return unixMicros * 10 + UUID_EPOCH_OFFSET;
    }

    /** A version 1 UUID with the 60-bit timestamp given. */
    private static UUID timeUuid(long timestamp)
    {
        long msb = ((timestamp & 0xFFFFFFFFL) << 32) | (((timestamp >>> 32) & 0xFFFFL) << 16) | 0x1000L |
                   ((timestamp >>> 48) & 0x0FFFL);
        UUID uuid = new UUID(msb, 0x9a8b7c6d5e4f3021L);
        assertThat(uuid.timestamp()).isEqualTo(timestamp);
        return uuid;
    }

    /** An accepted proposal of {@code test_ks.lwt}, as Paxos v1 saves it, with the timestamp of its ballot. */
    private static PartitionUpdate accept(TableMetadata paxos, int id, UUID ballot, ByteBuffer update, int version)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(paxos, ByteBufferUtil.bytes(id))
                                                               .timestamp((ballot.timestamp() - UUID_EPOCH_OFFSET) / 10)
                                                               .ttl(TTL);
        Row.SimpleBuilder row = builder.row(ByteBufferUtil.bytes(LWT));
        row.add("proposal_ballot", ByteBufferUtil.bytes(ballot))
           .add("proposal", update)
           .add("proposal_version", version);
        return builder.build();
    }

    /** A commit of a partition of the table {@code table}, as Paxos v1 saves it, at {@code version}. */
    private static PartitionUpdate commit(TableMetadata paxos, int id, UUID table, UUID ballot, int version)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(paxos, ByteBufferUtil.bytes(id))
                                                               .timestamp((ballot.timestamp() - UUID_EPOCH_OFFSET) / 10)
                                                               .ttl(TTL);
        builder.row(ByteBufferUtil.bytes(table))
               .add("most_recent_commit", emptyUpdate(id))
               .add("most_recent_commit_at", ByteBufferUtil.bytes(ballot))
               .add("most_recent_commit_version", version);
        return builder.build();
    }

    /** Adds a keyspace of the replication given, with a table {@code t} of the id given, to the schema of the node. */
    private static void addKeyspace(Dse51NodeFixture node, String keyspace, Map<String, String> replication, UUID table)
    throws IOException
    {
        List<String> keyspaceKey = List.of("keyspace_name");
        node.writeRows("system_schema", "keyspaces", keyspaceKey, List.of(),
                       DseNodeFixture.row(keyspace).with("durable_writes", true).with("replication", replication));
        node.writeRows("system_schema", "tables", keyspaceKey, List.of("table_name"),
                       DseNodeFixture.row(keyspace, "t").with("id", table).with("flags", Set.of("compound")));
        node.writeRows("system_schema", "columns", keyspaceKey, List.of("table_name", "column_name"),
                       DseNodeFixture.row(keyspace, "t", "id").with("clustering_order", "none")
                                     .with("column_name_bytes", ByteBufferUtil.bytes("id"))
                                     .with("kind", "partition_key")
                                     .with("position", 0)
                                     .with("type", "int"));
    }

    /**
     * An update of {@code test_ks.lwt} with no row, serialized at {@link MessagingService#VERSION_40}, whose layout is
     * the 3.0 one DSE 5.1 writes at 10 and 11 ({@link DseCompat#storedDecodingVersion}).
     */
    private static ByteBuffer emptyUpdate(int id)
    {
        TableMetadata table = TableMetadata.builder("test_ks", "lwt", TableId.fromUUID(LWT))
                                           .partitioner(Murmur3Partitioner.instance)
                                           .addPartitionKeyColumn("id", Int32Type.instance)
                                           .addRegularColumn("v", Int32Type.instance)
                                           .build();
        PartitionUpdate update = PartitionUpdate.emptyUpdate(table,
                                                             table.partitioner.decorateKey(ByteBufferUtil.bytes(id)));
        return PartitionUpdate.toBytes(update, MessagingService.VERSION_40);
    }

    /** The update of the first commit of {@code select-paxos.txt}: DSE 5.1.51's bytes at version 11. */
    private static ByteBuffer capturedCommit() throws IOException
    {
        String select = new String(Files.readAllBytes(DseFixtures.dse51().paxosSelect()), StandardCharsets.UTF_8);
        Matcher matcher = Pattern.compile("most_recent_commit +\\| 0x([0-9a-f]+)").matcher(select);
        assertThat(matcher.find()).as("a commit in %s", select).isTrue();
        assertThat(select).contains("most_recent_commit_version       | " + Dse51Fixtures.MESSAGING_VERSION);
        return ByteBufferUtil.hexToBytes(matcher.group(1));
    }

    /** Writes the updates, merged by partition, as one big sstable of system.paxos in {@code directory}. */
    private void writeSSTable(Path directory, TableMetadata paxos, List<PartitionUpdate> updates) throws IOException
    {
        Map<ByteBuffer, List<PartitionUpdate>> byKey = new LinkedHashMap<>();
        for (PartitionUpdate update : updates)
            byKey.computeIfAbsent(update.partitionKey().getKey(), k -> new ArrayList<>()).add(update);
        List<PartitionUpdate> merged = new ArrayList<>();
        byKey.values().forEach(list -> merged.add(PartitionUpdate.merge(list)));
        merged.sort((a, b) -> a.partitionKey().compareTo(b.partitionKey()));
        Descriptor descriptor = new Descriptor(new File(directory), "system", "paxos",
                                               new SequenceBasedSSTableId(generation++), BigFormat.getInstance());
        SerializationHeader header = new SerializationHeader(true, paxos, paxos.regularAndStaticColumns(),
                                                             EncodingStats.NO_STATS);
        try (SSTableTxnWriter writer = SSTableTxnWriter.create(TableMetadataRef.forOfflineTools(paxos), descriptor,
                                                               merged.size(), 0, null, false, header,
                                                               Collections.emptyList(), null))
        {
            for (PartitionUpdate update : merged)
                writer.append(update.unfilteredIterator());
            writer.finish(false, null);
        }
    }

    // ---- the tests ----

    /**
     * The rows DSE 5.1 stored at 11 and 10 are decoded through the stored-version mapping, HCD 2.0's at its own
     * version; the data centers come from the snapshot's system.local and system.peers.
     */
    @Test
    public void decodesTheRowsDse51StoredAndReadsTheSnapshotsSystemTables() throws IOException
    {
        Dse51NodeFixture node = node();
        TableMetadata dse = paxosMetadata(false);
        TableMetadata hcd = paxosMetadata(true);
        writeSSTable(paxosSnapshot(node), dse,
                     List.of(accept(dse, 10, timeUuid(base), capturedCommit(), MessagingService.VERSION_3014),
                             accept(dse, 11, timeUuid(base + 10), emptyUpdate(11), MessagingService.VERSION_3014),
                             accept(dse, 12, timeUuid(base + 20), emptyUpdate(12), MessagingService.VERSION_30)));
        writeSSTable(paxosDirectory(node), hcd,
                     List.of(accept(hcd, 13, timeUuid(base + 30), emptyUpdate(13), MessagingService.VERSION_40),
                             accept(hcd, 14, timeUuid(base + 40), emptyUpdate(14), DseCompat.DSE_68_VERSION)));
        Map<String, String> before = node.fingerprint();
        Set<String> scratchBefore = Dse51PreflightTest.scratchDirectories();

        Run run = run(node);
        assertThat(run.exitCode).as("%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(Dse51PreflightTest.scratchDirectories()).isEqualTo(scratchBefore);
        assertThat(run.report.rollbackTo).isEqualTo(NodeReport.DSE_51);
        assertThat(run.report.problems).isEmpty();
        assertThat(run.report.result).isEqualTo(PaxosRollbackReport.READS_LISTED);
        assertThat(run.report.dataCenter).isEqualTo("Cassandra");
        assertThat(run.report.dataCenterSource).isEqualTo("system.local of the snapshot " + TAG);
        assertThat(run.report.singleDataCenter).isTrue();
        assertThat(run.report.schemas).containsExactly("data directories", "snapshot " + TAG);
        // DSE 5.1.51's sstable, whose rounds are all committed, and the two written here
        assertThat(run.report.sstables).extracting(s -> s.format).containsOnly("big me");
        assertThat(run.report.sstables).filteredOn(s -> s.path.endsWith("me-1-big"))
                                       .singleElement()
                                       .satisfies(s -> {
                                           assertThat(s.error).isNull();
                                           assertThat(s.rowsListed).isZero();
                                       });

        PaxosRollbackReport.ListedRow captured = run.open(ByteBufferUtil.bytes(10));
        assertThat(captured.writtenBy).isEqualTo("DSE 5.1");
        assertThat(captured.version).isEqualTo(MessagingService.VERSION_3014);
        assertThat(captured.emptyProposal).isFalse();
        assertThat(captured.note).isNull();
        PaxosRollbackReport.ListedRow empty = run.open(ByteBufferUtil.bytes(11));
        assertThat(empty.writtenBy).isEqualTo("DSE 5.1");
        assertThat(empty.emptyProposal).isTrue();
        PaxosRollbackReport.ListedRow atTen = run.open(ByteBufferUtil.bytes(12));
        assertThat(atTen.writtenBy).isEqualTo("DSE 5.1");
        assertThat(atTen.version).isEqualTo(MessagingService.VERSION_30);
        assertThat(atTen.emptyProposal).isTrue();
        PaxosRollbackReport.ListedRow ofHcd = run.open(ByteBufferUtil.bytes(13));
        assertThat(ofHcd.writtenBy).isEqualTo("HCD 2.0");
        assertThat(ofHcd.source).isEqualTo("data directory");
        assertThat(ofHcd.emptyProposal).isTrue();
        // a DSE 6 version, which neither release of the cluster writes: listed, not decoded
        PaxosRollbackReport.ListedRow ofDse6 = run.open(ByteBufferUtil.bytes(14));
        assertThat(ofDse6.writtenBy).isEqualTo("unknown");
        assertThat(ofDse6.emptyProposal).isNull();
        assertThat(ofDse6.note).isEqualTo("proposal_version " + DseCompat.DSE_68_VERSION + " is not a known DSE 5.1 " +
                                          "or HCD 2.0 version: whether the proposal is empty is unknown");

        assertThat(run.report.partitions).hasSize(5).allSatisfy(p -> {
            assertThat(p.keyspace).isEqualTo("test_ks");
            assertThat(p.table).isEqualTo("lwt");
            assertThat(p.reads).singleElement().satisfies(r -> {
                assertThat(r.consistency).isEqualTo(PaxosRollback.SERIAL);
                assertThat(r.action).isEqualTo(PaxosRollbackReport.Action.READ);
            });
        });
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.SERIAL))
        .endsWith("CONSISTENCY SERIAL;\n" +
                  "SELECT \"id\" FROM \"test_ks\".\"lwt\" WHERE \"id\" = 10 LIMIT 1;\n" +
                  "SELECT \"id\" FROM \"test_ks\".\"lwt\" WHERE \"id\" = 11 LIMIT 1;\n" +
                  "SELECT \"id\" FROM \"test_ks\".\"lwt\" WHERE \"id\" = 12 LIMIT 1;\n" +
                  "SELECT \"id\" FROM \"test_ks\".\"lwt\" WHERE \"id\" = 13 LIMIT 1;\n" +
                  "SELECT \"id\" FROM \"test_ks\".\"lwt\" WHERE \"id\" = 14 LIMIT 1;\n");
        assertThat(run.out).startsWith("DSE 5.1 rollback: open Paxos rounds of this node")
                           .contains("; data center: Cassandra (system.local of the snapshot " + TAG + "); one data " +
                                     "center in the system tables of the snapshot")
                           .contains(", written by DSE 5.1 (version 11): proposal ")
                           .contains(", written by HCD 2.0 (version 12): empty proposal ");
    }

    /** Without the snapshot's system.peers the data centers are unknown, and the problem says where it looked. */
    @Test
    public void reportsTheSnapshotsSystemTablesItCannotRead() throws IOException
    {
        Dse51NodeFixture node = node();
        TableMetadata dse = paxosMetadata(false);
        writeSSTable(paxosSnapshot(node), dse,
                     List.of(accept(dse, 10, timeUuid(base), capturedCommit(), MessagingService.VERSION_3014)));
        try (Stream<Path> tables = Files.list(node.data.resolve("system")))
        {
            for (Path table : (Iterable<Path>) tables::iterator)
                if (table.getFileName().toString().startsWith("peers-"))
                    deleteTree(table.resolve("snapshots"));
        }

        Run run = run(node);
        assertThat(run.exitCode).as("%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.problems).containsExactly("no directory of system.peers of the snapshot " + TAG +
                                                        ": the data centers are unknown");
        assertThat(run.report.singleDataCenter).isNull();
        // the data center of this node is still known, from the snapshot's system.local
        assertThat(run.report.dataCenter).isEqualTo("Cassandra");
        assertThat(run.out).contains("the system tables of the snapshot do not tell whether the cluster has one " +
                                     "data center");
        PaxosRollbackReport.Partition partition = run.report.partitions.get(0);
        assertThat(run.report.partitions).hasSize(1);
        assertThat(partition.reads).extracting(r -> r.action).containsExactly(PaxosRollbackReport.Action.CHOOSE);
        assertThat(partition.reads.get(0).reason)
        .isEqualTo("keyspace test_ks: SimpleStrategy, replication factor 3 (the node counts are unknown: a factor " +
                   "above the nodes is not detected): SERIAL and LOCAL_SERIAL may be different quorums (the system " +
                   "tables of the snapshot do not show a single data center)");
    }

    /** A peer of the snapshot without a data center leaves them unknown; a damaged system.local is a problem. */
    @Test
    public void aPeerWithoutDataCenterOrADamagedLocalTableLeavesTheDataCentersUnknown() throws IOException
    {
        Dse51NodeFixture node = node();
        TableMetadata dse = paxosMetadata(false);
        writeSSTable(paxosSnapshot(node), dse,
                     List.of(accept(dse, 10, timeUuid(base), capturedCommit(), MessagingService.VERSION_3014)));
        node.writeRows("system", "peers", List.of("peer"), List.of(),
                       DseNodeFixture.row(InetAddress.getByName("127.0.0.9")).with("data_center", null));
        snapshotKeyspace(node.data.resolve("system"), TAG);
        // the guard: a system sstable outside the snapshot, so that the restore has not happened
        node.writeRows("system", "local", List.of("key"), List.of(),
                       DseNodeFixture.row("local").with("data_center", "Cassandra"));
        Run noDataCenter = run(node);
        assertThat(noDataCenter.report.problems).isEmpty();
        assertThat(noDataCenter.report.dataCenter).isEqualTo("Cassandra");
        assertThat(noDataCenter.report.singleDataCenter).isNull();

        try (Stream<Path> tables = Files.list(node.data.resolve("system")))
        {
            for (Path table : (Iterable<Path>) tables::iterator)
                if (table.getFileName().toString().startsWith("local-"))
                    try (Stream<Path> files = Files.list(table.resolve("snapshots").resolve(TAG)))
                    {
                        for (Path file : (Iterable<Path>) files::iterator)
                            if (file.getFileName().toString().endsWith("-Data.db"))
                                Files.write(file, new byte[]{ 1, 2, 3 });
                    }
        }
        Run damaged = run(node);
        assertThat(damaged.exitCode).as("%s%s", damaged.out, damaged.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(damaged.report.problems).hasSize(1);
        assertThat(damaged.report.problems.get(0)).startsWith("cannot read system.local of the snapshot " + TAG + ": ")
                                                  .endsWith(": the data centers are unknown");
    }

    /**
     * The tool runs in the storage mode NONE, where the pre-4.0 codec is off: the proposals DSE 5.1 stored at 10 and
     * 11 decode at 4.0 as in the DSE 5.1 mode the sstables were written in.
     */
    @Test
    public void decodesTheProposalsInTheStorageModeOfTheTool() throws IOException
    {
        Dse51NodeFixture node = node();
        TableMetadata dse = paxosMetadata(false);
        writeSSTable(paxosSnapshot(node), dse,
                     List.of(accept(dse, 10, timeUuid(base), capturedCommit(), MessagingService.VERSION_3014),
                             accept(dse, 12, timeUuid(base + 20), emptyUpdate(12), MessagingService.VERSION_30)));
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        Run run;
        try
        {
            assertThat(DseCompat.enabled()).isFalse();
            run = run(node);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
        assertThat(run.exitCode).as("%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_READY);
        PaxosRollbackReport.ListedRow captured = run.open(ByteBufferUtil.bytes(10));
        assertThat(captured.writtenBy).isEqualTo("DSE 5.1");
        assertThat(captured.emptyProposal).isFalse();
        assertThat(captured.note).isNull();
        PaxosRollbackReport.ListedRow atTen = run.open(ByteBufferUtil.bytes(12));
        assertThat(atTen.emptyProposal).isTrue();
        assertThat(atTen.note).isNull();
    }

    /**
     * The data center given with --dc is checked against the snapshot's system.local; without that table it comes
     * from cassandra-rackdc.properties; a proposal below 3.0 is listed with its note.
     */
    @Test
    public void takesTheDataCenterFromTheOptionsOrTheRackdcFile() throws IOException
    {
        Dse51NodeFixture node = node();
        TableMetadata dse = paxosMetadata(false);
        int belowThree = MessagingService.VERSION_30 - 1;
        writeSSTable(paxosSnapshot(node), dse, List.of(accept(dse, 10, timeUuid(base), emptyUpdate(10), belowThree)));
        Run other = run(node, "--dc", "dc9");
        assertThat(other.exitCode).as("%s%s", other.out, other.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(other.report.dataCenter).isEqualTo("dc9");
        assertThat(other.report.problems)
        .contains("--dc dc9 but system.local of the snapshot " + TAG + " records data center Cassandra");
        PaxosRollbackReport.ListedRow old = other.open(ByteBufferUtil.bytes(10));
        assertThat(old.writtenBy).isEqualTo("unknown");
        assertThat(old.emptyProposal).isNull();
        assertThat(old.note).isEqualTo("proposal_version " + belowThree + " is not a known DSE 5.1 or HCD 2.0 " +
                                       "version: whether the proposal is empty is unknown");

        try (Stream<Path> tables = Files.list(node.data.resolve("system")))
        {
            for (Path table : (Iterable<Path>) tables::iterator)
                if (table.getFileName().toString().startsWith("local-"))
                    deleteTree(table.resolve("snapshots"));
        }
        Run rackdc = run(node);
        assertThat(rackdc.exitCode).as("%s%s", rackdc.out, rackdc.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(rackdc.report.dataCenter).isEqualTo("dc1");
        assertThat(rackdc.report.dataCenterSource).isEqualTo("cassandra-rackdc.properties");
        assertThat(rackdc.report.problems)
        .contains("no row in system.local of the snapshot " + TAG + ": the data centers are unknown");
        assertThat(rackdc.report.singleDataCenter).isNull();
    }

    /** A keyspace on DSE's EverywhereStrategy: as many replicas as the snapshot's system tables list nodes. */
    @Test
    public void countsTheReplicasOfEverywhereStrategyFromTheSnapshot() throws IOException
    {
        Dse51NodeFixture node = node();
        UUID everywhere = UUID.fromString("ffffffff-d9c8-11f1-9d05-ff904c15f3ab");
        addKeyspace(node, "everywhere", Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"), everywhere);
        TableMetadata hcd = paxosMetadata(true);
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(hcd, ByteBufferUtil.bytes(7))
                                                               .timestamp(FBUtilities.timestampMicros()).ttl(TTL);
        builder.row(ByteBufferUtil.bytes(everywhere))
               .add("proposal_ballot", ByteBufferUtil.bytes(timeUuid(base)))
               .add("proposal", emptyUpdate(7))
               .add("proposal_version", MessagingService.VERSION_40);
        writeSSTable(paxosDirectory(node), hcd, List.of(builder.build()));

        Run run = run(node);
        assertThat(run.exitCode).as("%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_READY);
        PaxosRollbackReport.Partition partition = run.report.partitions.get(0);
        assertThat(partition.keyspace).isEqualTo("everywhere");
        assertThat(partition.reads).singleElement().satisfies(r -> {
            assertThat(r.action).isEqualTo(PaxosRollbackReport.Action.READ);
            assertThat(r.reason).startsWith("keyspace everywhere: EverywhereStrategy (3 nodes in the system tables " +
                                            "of the snapshot, 3 in data center Cassandra)");
        });

        // at LOCAL_SERIAL: an upgraded node, as DSE 5.1, needs 2 of the 3 replicas, and 2 are up without this node
        String prefix = "keyspace everywhere: EverywhereStrategy (";
        String option = "; --serial-consistency everywhere=LOCAL_SERIAL: an upgraded node's LOCAL_QUORUM counts all ";
        PaxosRollbackReport.Read read = localSerialOfEverywhere(node);
        assertThat(read.action).isEqualTo(PaxosRollbackReport.Action.READ);
        assertThat(read.reason).isEqualTo(prefix + "3 nodes in the system tables of the snapshot, 3 in data center " +
                                          "Cassandra)" + option + "3 replicas and needs 2 in data center Cassandra, " +
                                          "and 2 are up without this node");

        // two more nodes in dc2: an upgraded node and DSE 5.1 need 3 of the 5 replicas in this data center, where 2
        // are up without this node; once DSE 5.1 runs, a quorum of 2 of the 3 can miss the other replica of a round
        node.writeRows("system", "peers", List.of("peer"), List.of(),
                       DseNodeFixture.row(InetAddress.getByName("127.0.0.10")).with("data_center", "dc2"),
                       DseNodeFixture.row(InetAddress.getByName("127.0.0.11")).with("data_center", "dc2"));
        PaxosRollbackReport.Read odd = localSerialOfEverywhere(node);
        assertThat(odd.action).isEqualTo(PaxosRollbackReport.Action.MANUAL);
        assertThat(odd.reason).isEqualTo(prefix + "5 nodes in the system tables of the snapshot, 3 in data center " +
                                         "Cassandra)" + option + "5 replicas and needs 3 in data center Cassandra, " +
                                         "and 2 are up without this node; once DSE runs, a quorum of the 3 replicas " +
                                         "with this node can miss those of a round it took part in: the round cannot " +
                                         "be protected");

        // one more in this data center: 4 of the 6 replicas, which the 4 of this data center make once DSE 5.1 runs
        node.writeRows("system", "peers", List.of("peer"), List.of(),
                       DseNodeFixture.row(InetAddress.getByName("127.0.0.12")).with("data_center", "Cassandra"));
        PaxosRollbackReport.Read even = localSerialOfEverywhere(node);
        assertThat(even.action).isEqualTo(PaxosRollbackReport.Action.AFTER_START);
        assertThat(even.reason).isEqualTo(prefix + "6 nodes in the system tables of the snapshot, 4 in data center " +
                                          "Cassandra)" + option + "6 replicas and needs 4 in data center Cassandra, " +
                                          "and 3 are up without this node; DSE 5.1 needs 4 of the 4, so the read " +
                                          "runs through this node once DSE runs, before another replica is rolled " +
                                          "back");

        // two more in dc2: 5 of the 8 replicas, and this data center has 4
        node.writeRows("system", "peers", List.of("peer"), List.of(),
                       DseNodeFixture.row(InetAddress.getByName("127.0.0.13")).with("data_center", "dc2"),
                       DseNodeFixture.row(InetAddress.getByName("127.0.0.14")).with("data_center", "dc2"));
        PaxosRollbackReport.Read manual = localSerialOfEverywhere(node);
        assertThat(manual.action).isEqualTo(PaxosRollbackReport.Action.MANUAL);
        assertThat(manual.reason).isEqualTo(prefix + "8 nodes in the system tables of the snapshot, 4 in data center " +
                                            "Cassandra)" + option + "8 replicas and needs 5 in data center " +
                                            "Cassandra, and 4 exist: no serial read can succeed");
    }

    /** Snapshots the system tables written, then runs at LOCAL_SERIAL for the keyspace everywhere. */
    private PaxosRollbackReport.Read localSerialOfEverywhere(Dse51NodeFixture node) throws IOException
    {
        snapshotKeyspace(node.data.resolve("system"), TAG);
        node.writeRows("system", "local", List.of("key"), List.of(),
                       DseNodeFixture.row("local").with("data_center", "Cassandra"));
        Run run = run(node, "--serial-consistency", "everywhere=LOCAL_SERIAL");
        assertThat(run.report.partitions).singleElement();
        assertThat(run.report.partitions.get(0).reads).singleElement();
        return run.report.partitions.get(0).reads.get(0);
    }

    /**
     * The commits of the data directory that the snapshot's big sstables lack, or hold at an earlier ballot, are listed
     * with the product that wrote them; the replication factors are counted against the nodes of the snapshot's
     * system.local and system.peers: 2 is read once DSE 5.1 runs on the node, 5 on 3 nodes cannot be read.
     */
    @Test
    public void listsTheCommitsTheRestoreDropsAndCountsTheSnapshotsNodes() throws IOException
    {
        Dse51NodeFixture node = node();
        UUID two = UUID.fromString("22222222-d9c8-11f1-9d05-ff904c15f3ab");
        UUID five = UUID.fromString("55555555-d9c8-11f1-9d05-ff904c15f3ab");
        String simple = "org.apache.cassandra.locator.SimpleStrategy";
        addKeyspace(node, "two", Map.of("class", simple, "replication_factor", "2"), two);
        addKeyspace(node, "five", Map.of("class", simple, "replication_factor", "5"), five);
        TableMetadata dse = paxosMetadata(false);
        TableMetadata hcd = paxosMetadata(true);
        writeSSTable(paxosSnapshot(node), dse,
                     List.of(commit(dse, 20, LWT, timeUuid(base), MessagingService.VERSION_3014),
                             commit(dse, 22, LWT, timeUuid(base + 20), MessagingService.VERSION_3014)));
        writeSSTable(paxosDirectory(node), hcd,
                     List.of(commit(hcd, 20, LWT, timeUuid(base + 10), MessagingService.VERSION_40),
                             commit(hcd, 21, LWT, timeUuid(base + 10), MessagingService.VERSION_40),
                             commit(hcd, 22, LWT, timeUuid(base + 20), MessagingService.VERSION_40),
                             commit(hcd, 30, two, timeUuid(base + 10), MessagingService.VERSION_40),
                             commit(hcd, 31, five, timeUuid(base + 10), MessagingService.VERSION_40)));
        // a commit DSE 5.1 left in the data directory before the upgrade, after the snapshot
        writeSSTable(paxosDirectory(node), dse, List.of(commit(dse, 23, LWT, timeUuid(base + 10),
                                                               MessagingService.VERSION_3014)));

        Path cql = temporaryFolder.getRoot().toPath().resolve("reads.cql");
        Run run = run(node, "--cql", cql.toString());
        assertThat(run.exitCode).as("%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.problems).isEmpty();
        // 22: the snapshot holds the same commit
        assertThat(run.report.partitions).extracting(p -> p.keyspace + ' ' + p.rowKey)
                                         .containsExactlyInAnyOrder("five " + hex(31), "test_ks " + hex(20),
                                                                    "test_ks " + hex(21), "test_ks " + hex(23),
                                                                    "two " + hex(30));
        assertThat(run.open(ByteBufferUtil.bytes(20)).commitNotInSnapshot).isTrue();
        assertThat(run.open(ByteBufferUtil.bytes(20)).writtenBy).isEqualTo("HCD 2.0");
        assertThat(run.open(ByteBufferUtil.bytes(23)).writtenBy).isEqualTo("DSE 5.1");
        assertThat(run.open(ByteBufferUtil.bytes(21)).source).isEqualTo("data directory");

        PaxosRollbackReport.Read rf2 = read(run, "two");
        assertThat(rf2.action).isEqualTo(PaxosRollbackReport.Action.AFTER_START);
        assertThat(rf2.reason).startsWith("keyspace two: SimpleStrategy, replication factor 2; ");
        PaxosRollbackReport.Read rf5 = read(run, "five");
        assertThat(rf5.action).isEqualTo(PaxosRollbackReport.Action.MANUAL);
        assertThat(rf5.reason)
        .startsWith("keyspace five: SimpleStrategy, replication factor 5 (3 nodes in the system tables of the " +
                    "snapshot); ")
        .endsWith("5 on 3 replicas: QUORUM needs 3, and 2 are up without this node; with an odd number of replicas, a " +
                  "read once DSE runs cannot protect a round");
        assertThat(new String(Files.readAllBytes(PaxosRollback.afterStartFile(cql)), StandardCharsets.UTF_8))
        .contains("CONSISTENCY SERIAL;\nSELECT \"id\" FROM \"two\".\"t\" WHERE \"id\" = 30 LIMIT 1;\n");
        assertThat(new String(Files.readAllBytes(cql), StandardCharsets.UTF_8))
        .contains("CONSISTENCY SERIAL;\n" +
                  "SELECT \"id\" FROM \"test_ks\".\"lwt\" WHERE \"id\" = 20 LIMIT 1;\n" +
                  "SELECT \"id\" FROM \"test_ks\".\"lwt\" WHERE \"id\" = 21 LIMIT 1;\n" +
                  "SELECT \"id\" FROM \"test_ks\".\"lwt\" WHERE \"id\" = 23 LIMIT 1;\n")
        .doesNotContain("\"two\".\"t\"", "\"five\".\"t\"");
    }

    private static String hex(int id)
    {
        return ByteBufferUtil.bytesToHex(ByteBufferUtil.bytes(id));
    }

    /** The one read of the one partition of a keyspace. */
    private static PaxosRollbackReport.Read read(Run run, String keyspace)
    {
        PaxosRollbackReport.Partition partition = run.report.partitions.stream()
                                                                       .filter(p -> keyspace.equals(p.keyspace))
                                                                       .findFirst()
                                                                       .orElseThrow(AssertionError::new);
        assertThat(partition.reads).hasSize(1);
        return partition.reads.get(0);
    }

    /** After a complete restore of system, every system sstable is the snapshot's: the run is refused. */
    @Test
    public void refusesARunAfterTheRestore() throws IOException
    {
        Dse51NodeFixture node = node();
        snapshotKeyspace(node.data.resolve("system"), TAG);
        Run run = run(node);
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).isEqualTo("no system sstable of the data directories [" + node.data + "] lies outside " +
                                      "the snapshot " + TAG + '\n');
        assertThat(run.report).isNull();
    }

    /** A node rolled back to DSE 6 keeps the DSE 6 path, even without its nodes/local, and has no rollback_to. */
    @Test
    public void aDse6NodeKeepsTheDse6Path() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath().toRealPath());
        snapshotKeyspace(node.data.resolve("system_schema"), TAG);
        // a system sstable outside the snapshot, as HCD 2.0 leaves it
        Path local = Files.createDirectories(node.data.resolve("system")
                                                      .resolve("local-7ad54392bcdd35a684174e047860b377"));
        Files.write(local.resolve("bb-1-bti-Data.db"), new byte[0]);
        Files.delete(node.metadata.resolve("nodes").resolve("local"));
        Run run = run(node.args("--paxos-rollback"));
        assertThat(run.report).as("%s%s", run.out, run.err).isNotNull();
        assertThat(run.report.rollbackTo).isNull();
        // the data centers are looked for in the nodes files, never in the snapshot's system tables
        assertThat(run.report.problems).noneMatch(p -> p.contains("of the snapshot " + TAG));
        assertThat(String.valueOf(run.report.dataCenterSource)).doesNotContain("of the snapshot");
        assertThat(run.out).startsWith("DSE 6 rollback: open Paxos rounds of this node");
    }

    private static void deleteTree(Path root) throws IOException
    {
        try (Stream<Path> paths = Files.walk(root))
        {
            for (Path path : (Iterable<Path>) paths.sorted(Comparator.reverseOrder())::iterator)
                Files.delete(path);
        }
    }
}
