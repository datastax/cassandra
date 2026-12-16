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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.ObjectReader;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.tools.dsepreflight.PaxosRollbackReport.Action;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.tools.dsepreflight.DseNodeFixture.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The Paxos rollback mode of {@code dsepreflight} ({@code --paxos-rollback}), run through its command line on a DSE
 * 6.8.65 node laid out from the fixtures ({@link DseNodeFixture}) as the rollback finds it: test tables added to its
 * schema, {@code system.paxos} sstables written with the rows Paxos v1 writes (a promise, an accepted proposal, a commit
 * that nulls the proposal, each with the timestamp of its ballot) in HCD 2.0's layout in the data directory, and in
 * DSE's layout in the {@code pre-hcd-<timestamp>} snapshot: the rows DSE 6.8.65 left on its test cluster
 * ({@link DseFixtures#paxosRows()}), and the cells of the sstables of the dump of a rollback
 * ({@link DseFixtures#paxosRollbackDump()}), written back cell by cell, in the {@code bti} format version {@code bb} DSE
 * 6.8 writes; and the sstable of {@code system.paxos} DSE 6.9.26 wrote itself ({@link DseFixtures#dse6926PaxosSSTableDirectory()}).
 */
@Category(SlowDseUpgradeTests.class)
public class PaxosRollbackTest
{
    private static final String TAG = "pre-hcd-20261003T155007Z";
    private static final TableId PAXOS_ID = TableId.fromString("b7b7f0c2-fd0a-3410-8c05-3ef614bb7c2d");
    private static final String PAXOS_DIRECTORY = "paxos-b7b7f0c2fd0a34108c053ef614bb7c2d";
    private static final int TTL = DseFixtures.PAXOS_DSE_TTL_SECONDS;
    /** The offset between the epochs of time UUIDs (1582-10-15) and of Unix, in 100 ns units. */
    private static final long UUID_EPOCH_OFFSET = 0x01b21dd213814000L;
    private static final int HCD_VERSION = MessagingService.VERSION_40;
    private static final List<String> KEYSPACES_KEY = List.of("keyspace_name");
    private static final List<String> TABLES_KEY = List.of("table_name");
    private static final List<String> COLUMNS_KEY = List.of("table_name", "column_name");
    private static final List<String> TYPES_KEY = List.of("type_name");
    private static final ObjectReader REPORT_READER = JsonUtils.JSON_OBJECT_MAPPER.readerFor(PaxosRollbackReport.class);
    private static final String SIMPLE = "org.apache.cassandra.locator.SimpleStrategy";
    private static final String NTS = "org.apache.cassandra.locator.NetworkTopologyStrategy";
    /** The keyspace of the table of DSE 6.9.26's sstable of system.paxos ({@code lab.lwt} on its test cluster). */
    private static final String DSE_6_9_26_KEYSPACE = "dse_6926";
    /** How a problem of a nodes file not read or not trusted ends, after the nodes directory. */
    private static final String DATA_CENTERS_UNKNOWN = ": the data centers are unknown";
    /** The problem of a data center that neither --dc, nor the nodes files, nor cassandra-rackdc.properties name. */
    private static final String UNKNOWN_DATA_CENTER = "this node's data center is unknown: neither --dc, nor the nodes files, nor " +
                                                      "cassandra-rackdc.properties name it";
    /** When DSE 6.9.26's sstable of system.paxos is read directly: 2026-10-03T12:00:00Z, before its cells expire. */
    private static final long DSE_6_9_26_READ_AT = 1791028800L;

    /** {@code rf3.px}: the id of {@code m5.px} in the rollback dump, so that the rows of the dump belong to it. */
    private static final UUID RF3 = UUID.fromString("0f59f853-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID RF2 = UUID.fromString("11111111-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID RF1 = UUID.fromString("22222222-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID COMPOSITE = UUID.fromString("33333333-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID TUPLE = UUID.fromString("44444444-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID LIST = UUID.fromString("55555555-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID UDT = UUID.fromString("66666666-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID VARINT = UUID.fromString("77777777-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID MULTI = UUID.fromString("88888888-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID MULTI_LOCAL1 = UUID.fromString("99999999-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID SIMPLE_MULTI = UUID.fromString("aaaaaaaa-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID DC1_ONLY = UUID.fromString("bbbbbbbb-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID TEXT = UUID.fromString("cccccccc-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID LOCAL = UUID.fromString("dddddddd-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID UNKNOWN_CLASS = UUID.fromString("eeeeeeee-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID EVERYWHERE = UUID.fromString("ffffffff-bf41-11f1-9b7d-b57cc343566d");
    private static final UUID NO_REPLICA = UUID.fromString("12121212-bf41-11f1-9b7d-b57cc343566d");

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    private int generation = 1;
    private final long base = timeUuidTimestamp(FBUtilities.timestampMicros() - TimeUnit.HOURS.toMicros(1));

    @BeforeClass
    public static void initialise()
    {
        // the sstables are written in DSE 6's trie version, as DSE 6.8 and a node upgraded from it write them
        try (WithProperties properties = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, "bb"))
        {
            DatabaseDescriptor.clientInitialization();
            assertThat(BtiFormat.getInstance().getLatestVersion().version).isEqualTo("bb");
        }
    }

    // ---- the runs ----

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

        PaxosRollbackReport.Partition partition(UUID cfId, String rowKeyHex)
        {
            return report.partitions.stream().filter(p -> p.cfId.equals(cfId.toString()) && p.rowKey.equals(rowKeyHex)).findFirst()
                                    .orElseThrow(() -> new AssertionError("no partition " + cfId + " 0x" + rowKeyHex + " in\n" + out));
        }

        List<PaxosRollbackReport.Partition> partitions(UUID cfId)
        {
            return report.partitions.stream().filter(p -> p.cfId.equals(cfId.toString())).collect(Collectors.toList());
        }

        /** The reads of a partition as {@code <consistency> <action>}. */
        List<String> reads(UUID cfId, ByteBuffer rowKey)
        {
            return partition(cfId, hex(rowKey)).reads.stream().map(r -> r.consistency + " " + r.action).collect(Collectors.toList());
        }
    }

    private Run run(DseNodeFixture node, String... extra) throws IOException
    {
        return run(node, temporaryFolder.getRoot().toPath().resolve("paxos-" + UUID.randomUUID() + ".json"), extra);
    }

    private static Run run(DseNodeFixture node, Path json, String... extra) throws IOException
    {
        List<String> args = new ArrayList<>(Arrays.asList(node.args("--paxos-rollback", "--json", json.toString())));
        args.addAll(Arrays.asList(extra));
        Run run = run(args.toArray(new String[0]));
        if (!Files.exists(json))
            return new Run(run.exitCode, run.out, run.err, null);
        byte[] report = Files.readAllBytes(json);
        DsePreflightTest.assertNoPlanDecisionIds(new String(report, StandardCharsets.UTF_8));
        return new Run(run.exitCode, run.out, run.err, REPORT_READER.readValue(report));
    }

    /** A run of the tool with exactly these arguments. */
    private static Run run(String[] args)
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exitCode;
        try (PrintStream outStream = new PrintStream(out, true, StandardCharsets.UTF_8);
             PrintStream errStream = new PrintStream(err, true, StandardCharsets.UTF_8))
        {
            exitCode = DsePreflight.run(args, outStream, errStream);
        }
        DsePreflightTest.assertNoPlanDecisionIds(out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
        return new Run(exitCode, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8), null);
    }

    private static Run assertExit(Run run, int exitCode)
    {
        assertThat(run.exitCode).as("exit code; output:\n%s%s", run.out, run.err).isEqualTo(exitCode);
        return run;
    }

    private static PaxosRollbackReport.Read only(PaxosRollbackReport.Partition partition)
    {
        assertThat(partition.reads).hasSize(1);
        return partition.reads.get(0);
    }

    // ---- the node ----

    /** The DSE 6.8.65 node of the fixtures with the test tables, a snapshot of its schema, and no Paxos state yet. */
    private DseNodeFixture node() throws IOException
    {
        // on its real path: a problem names the real path of a directory reached through a symbolic link
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath().toRealPath());
        addKeyspace(node, "rf3", simple(3));
        addKeyspace(node, "rf2", simple(2));
        addKeyspace(node, "rf1", simple(1));
        addKeyspace(node, "multi", Map.of("class", NTS, "dc1", "3", "dc2", "3"));
        addKeyspace(node, "multi_local1", Map.of("class", NTS, "dc1", "1", "dc2", "2"));
        addKeyspace(node, "simple_multi", simple(3));
        addKeyspace(node, "dc1_only", Map.of("class", NTS, "dc1", "3"));
        addKeyspace(node, "local_ks", Map.of("class", "org.apache.cassandra.locator.LocalStrategy"));
        addKeyspace(node, "unknown_class", Map.of("class", "com.example.ShardedStrategy", "shards", "4"));
        addKeyspace(node, "everywhere", Map.of("class", "org.apache.cassandra.locator.EverywhereStrategy"));
        addKeyspace(node, "no_replica", Map.of("class", NTS, "dc1", "0"));
        node.writeRows("system_schema", "types", KEYSPACES_KEY, TYPES_KEY,
                       row("rf3", "addr").with("field_names", List.of("street", "zip")).with("field_types", List.of("text", "int")));
        addTable(node, "rf3", "px", RF3, List.of(column("id", "int")));
        addTable(node, "rf2", "t", RF2, List.of(column("id", "int")));
        addTable(node, "rf1", "t", RF1, List.of(column("id", "int")));
        addTable(node, "rf3", "composite", COMPOSITE, List.of(column("a", "text"), column("b", "bigint")));
        addTable(node, "rf3", "tuple_key", TUPLE, List.of(column("k", "frozen<tuple<int, text>>")));
        addTable(node, "rf3", "list_key", LIST, List.of(column("k", "frozen<list<int>>")));
        addTable(node, "rf3", "udt_key", UDT, List.of(column("u", "frozen<addr>"), column("n", "int")));
        addTable(node, "rf3", "varint_key", VARINT, List.of(column("k", "varint")));
        addTable(node, "rf3", "text_key", TEXT, List.of(column("k", "text")));
        addTable(node, "multi", "t", MULTI, List.of(column("id", "int")));
        addTable(node, "multi_local1", "t", MULTI_LOCAL1, List.of(column("id", "int")));
        addTable(node, "simple_multi", "t", SIMPLE_MULTI, List.of(column("id", "int")));
        addTable(node, "dc1_only", "t", DC1_ONLY, List.of(column("id", "int")));
        addTable(node, "local_ks", "t", LOCAL, List.of(column("id", "int")));
        addTable(node, "unknown_class", "t", UNKNOWN_CLASS, List.of(column("id", "int")));
        addTable(node, "everywhere", "t", EVERYWHERE, List.of(column("id", "int")));
        addTable(node, "no_replica", "t", NO_REPLICA, List.of(column("id", "int")));
        snapshotSchema(node);
        // HCD 2.0 flushes system.local at the drain: only the name of the file is looked at
        Path local = Files.createDirectories(node.data.resolve("system").resolve("local-7ad54392bcdd35a684174e047860b377"));
        Files.write(local.resolve("bb-1-bti-Data.db"), new byte[0]);
        return node;
    }

    /** {@link #node()} with an empty snapshot of system.paxos: DSE had no Paxos state when the snapshot was taken. */
    private DseNodeFixture nodeWithEmptyPaxosSnapshot() throws IOException
    {
        DseNodeFixture node = node();
        Files.createDirectories(paxosSnapshot(node));
        return node;
    }

    /** Makes the nodes files of {@code node} list three nodes in dc1, this node's, and three in dc2. */
    private static void twoDataCentersOfThreeNodes(DseNodeFixture node) throws IOException
    {
        node.editPeers(peers -> peers.get(0).put("data_center", "dc2"));
        for (int lastOctet : new int[]{ 198, 199, 200 })
            addPeer(node, lastOctet);
        node.editPeers(peers -> peers.get(4).put("data_center", "dc1"));
    }

    /**
     * Adds to nodes/peers a copy of its first peer, in its data center, with the address 192.0.2.{@code lastOctet}
     * (as DSE writes an address: its bytes) and a host id of its own.
     */
    private static void addPeer(DseNodeFixture node, int lastOctet) throws IOException
    {
        byte[] address = { (byte) 192, 0, 2, (byte) lastOctet };
        node.editPeers(peers -> {
            Map<String, Object> peer = new LinkedHashMap<>(peers.get(0));
            for (String key : List.of("peer", "broadcast_address", "listen_address"))
                if (peer.containsKey(key))
                    peer.put(key, address);
            // DSE writes a host id as its two longs
            peer.put("host_id", List.of(0L, (long) lastOctet));
            peers.add(peer);
        });
    }

    private static Map<String, String> simple(int replicationFactor)
    {
        return Map.of("class", SIMPLE, "replication_factor", Integer.toString(replicationFactor));
    }

    private static void addKeyspace(DseNodeFixture node, String keyspace, Map<String, String> replication) throws IOException
    {
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(), row(keyspace).with("durable_writes", true).with("replication", replication));
    }

    /** A partition key column of a test table. */
    private static final class KeyColumn
    {
        final String name;
        final String type;

        KeyColumn(String name, String type)
        {
            this.name = name;
            this.type = type;
        }
    }

    private static KeyColumn column(String name, String type)
    {
        return new KeyColumn(name, type);
    }

    /** Adds a table with the partition key columns given, a clustering column {@code ck} and a regular column {@code v}. */
    private static void addTable(DseNodeFixture node, String keyspace, String table, UUID id, List<KeyColumn> partitionKey) throws IOException
    {
        node.writeRows("system_schema", "tables", KEYSPACES_KEY, TABLES_KEY, row(keyspace, table).with("id", id).with("flags", Collections.singleton("compound")));
        List<DseNodeFixture.SchemaRow> columns = new ArrayList<>();
        for (int i = 0; i < partitionKey.size(); i++)
            columns.add(columnRow(keyspace, table, partitionKey.get(i).name, "partition_key", i, partitionKey.get(i).type));
        columns.add(columnRow(keyspace, table, "ck", "clustering", 0, "int"));
        columns.add(columnRow(keyspace, table, "v", "regular", -1, "int"));
        node.writeRows("system_schema", "columns", KEYSPACES_KEY, COLUMNS_KEY, columns.toArray(new DseNodeFixture.SchemaRow[0]));
    }

    private static DseNodeFixture.SchemaRow columnRow(String keyspace, String table, String name, String kind, int position, String type)
    {
        return row(keyspace, table, name).with("clustering_order", "clustering".equals(kind) ? "asc" : "none")
                                         .with("column_name_bytes", ByteBufferUtil.bytes(name))
                                         .with("kind", kind)
                                         .with("position", position)
                                         .with("type", type);
    }

    /** Copies the sstables of the schema tables into their snapshot {@link #TAG}, as {@code nodetool snapshot} links them. */
    private static void snapshotSchema(DseNodeFixture node) throws IOException
    {
        try (Stream<Path> tables = Files.list(node.data.resolve("system_schema")))
        {
            for (Path table : (Iterable<Path>) tables::iterator)
            {
                Path snapshot = Files.createDirectories(table.resolve("snapshots").resolve(TAG));
                try (Stream<Path> files = Files.list(table))
                {
                    for (Path file : (Iterable<Path>) files::iterator)
                        if (Files.isRegularFile(file))
                            Files.copy(file, snapshot.resolve(file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }

    private static Path paxosDirectory(DseNodeFixture node)
    {
        return node.data.resolve("system").resolve(PAXOS_DIRECTORY);
    }

    private static Path paxosSnapshot(DseNodeFixture node)
    {
        return paxosDirectory(node).resolve("snapshots").resolve(TAG);
    }

    // ---- system.paxos rows ----

    /** system.paxos as HCD 2.0 has it ({@code in_progress_read_ballot} included) or as DSE 6.8 has it. */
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

    /** The 60-bit timestamp of a time UUID at {@code unixMicros}. */
    private static long timeUuidTimestamp(long unixMicros)
    {
        return unixMicros * 10 + UUID_EPOCH_OFFSET;
    }

    /** A version 1 UUID with the 60-bit timestamp given. */
    private static UUID timeUuid(long timestamp)
    {
        long msb = ((timestamp & 0xFFFFFFFFL) << 32) | (((timestamp >>> 32) & 0xFFFFL) << 16) | 0x1000L | ((timestamp >>> 48) & 0x0FFFL);
        UUID uuid = new UUID(msb, 0x9a8b7c6d5e4f3021L);
        assertThat(uuid.timestamp()).isEqualTo(timestamp);
        return uuid;
    }

    private static long micros(UUID ballot)
    {
        return (ballot.timestamp() - UUID_EPOCH_OFFSET) / 10;
    }

    /**
     * The cells of one write of a row of system.paxos, at the timestamp given, with the TTL given (none when null); a null
     * value deletes the cell.
     */
    private static PartitionUpdate cells(TableMetadata paxos, ByteBuffer rowKey, UUID cfId, long timestamp, Integer ttl, Object... columnsAndValues)
    {
        Map<String, Object> values = new LinkedHashMap<>();
        for (int i = 0; i < columnsAndValues.length; i += 2)
        {
            Object value = columnsAndValues[i + 1];
            values.put((String) columnsAndValues[i], value instanceof UUID ? ByteBufferUtil.bytes((UUID) value) : value);
        }
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(paxos, rowKey).timestamp(timestamp);
        if (ttl != null)
            builder.ttl(ttl);
        Row.SimpleBuilder row = builder.row(ByteBufferUtil.bytes(cfId));
        values.forEach(row::add);
        return builder.build();
    }

    private static PartitionUpdate cells(TableMetadata paxos, ByteBuffer rowKey, UUID cfId, long timestamp, Object... columnsAndValues)
    {
        return cells(paxos, rowKey, cfId, timestamp, TTL, columnsAndValues);
    }

    /** A promise, as Paxos v1 saves it. */
    private static PartitionUpdate promise(TableMetadata paxos, ByteBuffer rowKey, UUID cfId, UUID ballot)
    {
        return cells(paxos, rowKey, cfId, micros(ballot), "in_progress_ballot", ballot);
    }

    /** An accepted proposal, as Paxos v1 saves it. */
    private static PartitionUpdate accept(TableMetadata paxos, ByteBuffer rowKey, UUID cfId, UUID ballot, ByteBuffer update, int version)
    {
        return cells(paxos, rowKey, cfId, micros(ballot), "proposal_ballot", ballot, "proposal", update, "proposal_version", version);
    }

    /** A commit, as Paxos v1 saves it: the proposal is deleted. */
    private static PartitionUpdate commit(TableMetadata paxos, ByteBuffer rowKey, UUID cfId, UUID ballot, ByteBuffer update, int version)
    {
        return cells(paxos, rowKey, cfId, micros(ballot), "proposal_ballot", null, "proposal", null, "proposal_version", null,
                     "most_recent_commit_at", ballot, "most_recent_commit", update, "most_recent_commit_version", version);
    }

    /** An empty proposal of HCD 2.0 for the table {@code cfId}: what serial reads propose. */
    private PartitionUpdate emptyProposal(TableMetadata paxos, UUID cfId, ByteBuffer rowKey)
    {
        return accept(paxos, rowKey, cfId, timeUuid(base), emptyUpdate(cfId, rowKey, HCD_VERSION), HCD_VERSION);
    }

    /** An update of the table {@code cfId} with no row, serialized at {@code version}. */
    private static ByteBuffer emptyUpdate(UUID cfId, ByteBuffer rowKey, int version)
    {
        TableMetadata table = TableMetadata.builder("ks", "t", TableId.fromUUID(cfId)).partitioner(Murmur3Partitioner.instance)
                                           .addPartitionKeyColumn("k", BytesType.instance).build();
        return PartitionUpdate.toBytes(PartitionUpdate.emptyUpdate(table, table.partitioner.decorateKey(rowKey)), version);
    }

    /** An update of {@code rf3.px} setting {@code v}, serialized at {@code version}. */
    private static ByteBuffer update(int id, int value, int version)
    {
        TableMetadata table = TableMetadata.builder("rf3", "px", TableId.fromUUID(RF3)).partitioner(Murmur3Partitioner.instance)
                                           .addPartitionKeyColumn("id", Int32Type.instance).addClusteringColumn("ck", Int32Type.instance)
                                           .addRegularColumn("v", Int32Type.instance).build();
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(table, id).timestamp(FBUtilities.timestampMicros());
        builder.row(1).add("v", value);
        return PartitionUpdate.toBytes(builder.build(), version);
    }

    /** Writes the updates, merged by partition, as one sstable of system.paxos in {@code directory}; returns its descriptor. */
    private Descriptor writeSSTable(Path directory, TableMetadata paxos, SSTableFormat<?, ?> format, List<PartitionUpdate> updates) throws IOException
    {
        Files.createDirectories(directory);
        Map<ByteBuffer, List<PartitionUpdate>> byKey = new LinkedHashMap<>();
        for (PartitionUpdate update : updates)
            byKey.computeIfAbsent(update.partitionKey().getKey(), k -> new ArrayList<>()).add(update);
        List<PartitionUpdate> merged = new ArrayList<>();
        byKey.values().forEach(list -> merged.add(PartitionUpdate.merge(list)));
        merged.sort((a, b) -> a.partitionKey().compareTo(b.partitionKey()));
        Descriptor descriptor = new Descriptor(new File(directory), "system", "paxos", new SequenceBasedSSTableId(generation++), format);
        SerializationHeader header = new SerializationHeader(true, paxos, paxos.regularAndStaticColumns(), EncodingStats.NO_STATS);
        try (SSTableTxnWriter writer = SSTableTxnWriter.create(TableMetadataRef.forOfflineTools(paxos), descriptor, merged.size(), 0, null, false, header,
                                                               Collections.emptyList(), null))
        {
            for (PartitionUpdate update : merged)
                writer.append(update.unfilteredIterator());
            writer.finish(false, null);
        }
        return descriptor;
    }

    private static ByteBuffer intKey(int id)
    {
        return ByteBufferUtil.bytes(id);
    }

    private static String hex(ByteBuffer bytes)
    {
        return ByteBufferUtil.bytesToHex(bytes);
    }

    // ---- the open rounds ----

    @Test
    public void listsTheOpenRoundsOfHcdSSTablesAndWritesTheSerialReads() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        int version = HCD_VERSION;
        UUID c1 = timeUuid(base);
        UUID p2 = timeUuid(base + 20);
        // the commit's time_low is near its end, the later proposal's has wrapped: the text of the proposal sorts first
        long wrap = (base & ~0xFFFFFFFFL) | 0xFFFFFF00L;
        UUID early = timeUuid(wrap);
        UUID late = timeUuid(wrap + 0x200);
        assertThat(late.toString()).isLessThan(early.toString());
        assertThat(late.timestamp()).isGreaterThan(early.timestamp());

        List<PartitionUpdate> updates = new ArrayList<>();
        // 1: committed (the commit deletes the proposal): not open
        updates.add(promise(paxos, intKey(1), RF3, c1));
        updates.add(accept(paxos, intKey(1), RF3, c1, update(1, 10, version), version));
        updates.add(commit(paxos, intKey(1), RF3, timeUuid(base + 1), update(1, 10, version), version));
        // 2: a non-empty proposal accepted after the last commit: open
        updates.add(commit(paxos, intKey(2), RF3, c1, update(2, 1, version), version));
        updates.add(promise(paxos, intKey(2), RF3, p2));
        updates.add(accept(paxos, intKey(2), RF3, p2, update(2, 2, version), version));
        // 3: an empty proposal and no commit (a serial read on a partition never written by an LWT): open
        updates.add(promise(paxos, intKey(3), RF3, p2));
        updates.add(accept(paxos, intKey(3), RF3, p2, emptyUpdate(RF3, intKey(3), version), version));
        // 4: a promise only: not open
        updates.add(commit(paxos, intKey(4), RF3, c1, update(4, 1, version), version));
        updates.add(promise(paxos, intKey(4), RF3, p2));
        // 5: the proposal is later than the commit although its text sorts before it: open
        updates.add(commit(paxos, intKey(5), RF3, early, update(5, 1, version), version));
        updates.add(cells(paxos, intKey(5), RF3, micros(late), "proposal_ballot", late, "proposal", update(5, 2, version), "proposal_version", version));
        // 6: the proposal is earlier than the commit although its text sorts after it: not open
        updates.add(cells(paxos, intKey(6), RF3, micros(early), "proposal_ballot", early, "proposal", update(6, 2, version), "proposal_version", version));
        updates.add(cells(paxos, intKey(6), RF3, micros(late), "most_recent_commit_at", late, "most_recent_commit", update(6, 1, version),
                          "most_recent_commit_version", version));
        // 7: proposal and commit at the same ballot: not open
        updates.add(cells(paxos, intKey(7), RF3, micros(p2), "proposal_ballot", p2, "proposal", update(7, 2, version), "proposal_version", version,
                          "most_recent_commit_at", p2, "most_recent_commit", update(7, 2, version), "most_recent_commit_version", version));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), updates);

        Path cql = temporaryFolder.getRoot().toPath().resolve("reads.cql");
        Map<String, String> before = node.fingerprint();
        Run run = assertExit(run(node, "--cql", cql.toString()), DsePreflight.EXIT_READY);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(run.report.result).isEqualTo(PaxosRollbackReport.READS_LISTED);
        assertThat(run.report.kind).isEqualTo(PaxosRollbackReport.KIND);
        assertThat(run.report.dataCenter).isEqualTo("dc1");
        assertThat(run.report.singleDataCenter).isTrue();
        assertThat(run.report.snapshot).isEqualTo(TAG);
        assertThat(run.report.problems).isEmpty();
        assertThat(run.report.schemas).containsExactly("data directories", "snapshot " + TAG);
        assertThat(run.report.rowsRead).isEqualTo(7);
        assertThat(run.report.sstables).hasSize(1);
        assertThat(run.report.sstables.get(0).source).isEqualTo("data directory");
        assertThat(run.report.sstables.get(0).format).isEqualTo("bti bb");
        assertThat(run.report.sstables.get(0).rowsListed).isEqualTo(7);
        // the open rounds, and the commits of HCD 2.0, which the snapshot (empty: DSE had no Paxos state) does not hold
        assertThat(run.report.partitions).extracting(p -> p.rowKey).containsExactly(hex(intKey(1)), hex(intKey(2)), hex(intKey(3)), hex(intKey(4)),
                                                                                    hex(intKey(5)), hex(intKey(6)), hex(intKey(7)));
        for (int id : new int[]{ 1, 4, 6, 7 })
        {
            PaxosRollbackReport.Partition committed = run.partition(RF3, hex(intKey(id)));
            assertThat(committed.rowsListed).hasSize(1);
            assertThat(committed.rowsListed.get(0).commitNotInSnapshot).isTrue();
            assertThat(committed.rowsListed.get(0).proposalBallot).isNull();
            assertThat(only(committed).action).isEqualTo(Action.READ);
        }

        PaxosRollbackReport.Partition two = run.partition(RF3, hex(intKey(2)));
        assertThat(two.keyspace).isEqualTo("rf3");
        assertThat(two.table).isEqualTo("px");
        assertThat(two.where).isEqualTo("\"id\" = 2");
        assertThat(two.select).isEqualTo("SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 2 LIMIT 1;");
        assertThat(only(two).consistency).isEqualTo("SERIAL");
        assertThat(only(two).action).isEqualTo(Action.READ);
        assertThat(only(two).reason).isEqualTo("keyspace rf3: SimpleStrategy, replication factor 3; every replica is in this node's data center, so SERIAL and " +
                                               "LOCAL_SERIAL are the same quorum: total replication factor 3");
        assertThat(two.rowsListed).hasSize(1);
        PaxosRollbackReport.ListedRow row = two.rowsListed.get(0);
        assertThat(row.source).isEqualTo("data directory");
        assertThat(row.writtenBy).isEqualTo("HCD 2.0");
        assertThat(row.version).isEqualTo(version);
        assertThat(row.emptyProposal).isFalse();
        assertThat(row.note).isNull();
        assertThat(row.proposalBallot).isEqualTo(p2.toString());
        assertThat(row.mostRecentCommitAt).isEqualTo(c1.toString());
        assertThat(row.commitNotInSnapshot).isNull();

        PaxosRollbackReport.ListedRow three = run.partition(RF3, hex(intKey(3))).rowsListed.get(0);
        assertThat(three.emptyProposal).isTrue();
        assertThat(three.mostRecentCommitAt).isNull();
        assertThat(run.partition(RF3, hex(intKey(5))).rowsListed.get(0).proposalBallot).isEqualTo(late.toString());

        String serial = PaxosRollback.cql(run.report, PaxosRollback.SERIAL);
        assertThat(new String(Files.readAllBytes(cql), StandardCharsets.UTF_8)).isEqualTo(serial);
        assertThat(serial).endsWith("CONSISTENCY SERIAL;\n" +
                                    "SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 1 LIMIT 1;\n" +
                                    "SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 2 LIMIT 1;\n" +
                                    "SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 3 LIMIT 1;\n" +
                                    "SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 4 LIMIT 1;\n" +
                                    "SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 5 LIMIT 1;\n" +
                                    "SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 6 LIMIT 1;\n" +
                                    "SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 7 LIMIT 1;\n")
                          .contains("Run it through another node, with every other replica of these partitions up")
                          .contains("Do not start DSE before every read has succeeded.")
                          .doesNotContain("nodes files");
        Path local = temporaryFolder.getRoot().toPath().resolve("reads-local-serial.cql");
        assertThat(new String(Files.readAllBytes(local), StandardCharsets.UTF_8)).contains("Run it through another node of data center dc1")
                                                                                 .endsWith("-- No read is needed at LOCAL_SERIAL.\n")
                                                                                 .doesNotContain("CONSISTENCY");
        assertThat(run.report.cqlFile).isEqualTo(cql.toAbsolutePath().toString());
        assertThat(run.report.cqlLocalSerialFile).isEqualTo(local.toAbsolutePath().toString());
        assertThat(new String(Files.readAllBytes(temporaryFolder.getRoot().toPath().resolve("reads-after-start.cql")), StandardCharsets.UTF_8))
            .endsWith("-- No read is needed after DSE starts.\n");
        assertThat(run.out).contains("Precondition, not verified by the tool: HCD 2.0 stopped after a successful drain")
                           .contains("Result: READS_LISTED (7 partitions listed; reads listed: 7 at SERIAL, 0 at LOCAL_SERIAL, 0 after DSE starts; 0 need no read, " +
                                     "0 cannot be protected, 0 need their serial consistency, 0 to handle by hand)")
                           .contains("  rf3.px\n    READ at SERIAL: keyspace rf3: SimpleStrategy, replication factor 3; ")
                           .contains("    \"id\" = 3: READ at SERIAL\n")
                           .contains("open in data directory, " + new File(run.report.sstables.get(0).path).name() +
                                     ", written by HCD 2.0 (version " + version + "): empty proposal " + p2 + ", no commit")
                           .contains("commit in data directory, " + new File(run.report.sstables.get(0).path).name() + ", written by HCD 2.0 (version " +
                                     version + "): " + timeUuid(base + 1) + ", which the snapshot does not hold")
                           .contains("cqlsh input written to " + cql.toAbsolutePath() + " (7 reads at SERIAL) and " +
                                     local.toAbsolutePath() + " (0 reads at LOCAL_SERIAL)")
                           .contains("only if they were made at QUORUM or LOCAL_QUORUM: a commit at ONE or ANY may " +
                                     "exist on this node only")
                           // no read after DSE starts: its file is not named
                           .doesNotContain("reads-after-start.cql");
    }

    /** The cells of the sstables of the rollback dump, by sstable ({@code bb-7}, {@code bb-8}, {@code bb-3}). */
    private static Map<String, List<PartitionUpdate>> rollbackDumpSSTables() throws IOException
    {
        Map<String, List<PartitionUpdate>> sstables = new LinkedHashMap<>();
        TableMetadata hcd = paxosMetadata(true);
        TableMetadata dse = paxosMetadata(false);
        Pattern section = Pattern.compile("^### .*/(bb-\\d+)-bti-Data\\.db$");
        Pattern rowLine = Pattern.compile("^\\[([0-9a-f]+)]@\\d+ Row\\[info=\\[ts=EMPTY] ]: ([0-9a-f-]+) \\| (.*)$");
        Pattern cellPattern = Pattern.compile("\\[(\\w+)=(\\S+) ts=(\\d+)(?: ttl=(\\d+))?(?: ldt=\\d+)?]");
        String current = null;
        int cellCount = 0;
        for (String line : Files.readAllLines(DseFixtures.paxosRollbackDump()))
        {
            Matcher m = section.matcher(line);
            if (m.matches())
            {
                current = m.group(1);
                sstables.put(current, new ArrayList<>());
                continue;
            }
            m = rowLine.matcher(line);
            if (!m.matches())
                continue;
            ByteBuffer key = ByteBufferUtil.hexToBytes(m.group(1));
            UUID cfId = UUID.fromString(m.group(2));
            Matcher cell = cellPattern.matcher(m.group(3));
            while (cell.find())
            {
                String name = cell.group(1);
                String text = cell.group(2);
                Object value = "<tombstone>".equals(text) ? null
                                                          : name.endsWith("_version") ? (Object) Integer.valueOf(text)
                                                          : name.endsWith("ballot") || name.endsWith("_at") ? (Object) UUID.fromString(text)
                                                          : ByteBufferUtil.hexToBytes(text);
                Integer ttl = cell.group(4) == null ? null : Integer.valueOf(cell.group(4));
                sstables.get(current).add(cells("bb-3".equals(current) ? dse : hcd, key, cfId, Long.parseLong(cell.group(3)), ttl, name, value));
                cellCount++;
            }
        }
        assertThat(sstables.keySet()).containsExactly("bb-7", "bb-8", "bb-3");
        assertThat(cellCount).isEqualTo(15 * 7 + 5 + 3 * 7 + 2 * 7 + 5);
        return sstables;
    }

    @Test
    public void readsTheRowsOfTheRollbackDumpCellByCell() throws IOException
    {
        DseNodeFixture node = node();
        Map<String, List<PartitionUpdate>> sstables = rollbackDumpSSTables();
        // before the restore: bb-7 and bb-8 in the data directory, DSE's bb-3 in the snapshot
        writeSSTable(paxosDirectory(node), paxosMetadata(true), BtiFormat.getInstance(), sstables.get("bb-7"));
        writeSSTable(paxosDirectory(node), paxosMetadata(true), BtiFormat.getInstance(), sstables.get("bb-8"));
        writeSSTable(paxosSnapshot(node), paxosMetadata(false), BtiFormat.getInstance(), sstables.get("bb-3"));

        Map<String, String> before = node.fingerprint();
        Run run = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(run.report.sstables).extracting(s -> s.source + " " + s.rows + " " + s.rowsListed)
                                       .containsExactly("data directory 16 15", "data directory 3 3", "snapshot " + TAG + " 3 2");
        assertRollbackDumpPartitions(run);
    }

    /**
     * The 15 partitions of the rollback dump listed: HCD 2.0's in the data directory, DSE's {@code bb-3} in the snapshot;
     * the open rows, and the commits of HCD 2.0's {@code bb-8} (ids 10, 11 and 20), which the snapshot does not hold.
     */
    private static void assertRollbackDumpPartitions(Run run)
    {
        // ids 10 and 11 (DSE), 20 to 22 (HCD 2.0, non-empty), 100 to 109 (HCD 2.0, empty); not id 12 (no proposal ballot,
        // and the commit of the snapshot)
        List<Integer> ids = new ArrayList<>(List.of(10, 11, 20, 21, 22));
        for (int id = 100; id < 110; id++)
            ids.add(id);
        assertThat(run.partitions(RF3)).extracting(p -> p.where).containsExactlyElementsOf(ids.stream().map(id -> "\"id\" = " + id).collect(Collectors.toList()));
        for (int id : ids)
        {
            PaxosRollbackReport.Partition partition = run.partition(RF3, hex(intKey(id)));
            assertThat(only(partition).action).isEqualTo(Action.READ);
            List<PaxosRollbackReport.ListedRow> rows = partition.rowsListed;
            if (id < 20)
            {
                // open in DSE's sstable of the snapshot and in HCD 2.0's compaction of it, written by DSE
                assertThat(rows).extracting(r -> r.source + " " + r.writtenBy + " " + r.version + " " + r.emptyProposal + " " + r.commitNotInSnapshot)
                                .containsExactlyInAnyOrder("data directory DSE 1024 false null", "snapshot " + TAG + " DSE 1024 false null",
                                                           "data directory HCD 2.0 12 null true");
            }
            else
            {
                List<String> expected = new ArrayList<>(List.of("data directory HCD 2.0 12 " + (id >= 100) + " null"));
                if (id == 20)
                    expected.add("data directory HCD 2.0 12 null true");
                assertThat(rows).extracting(r -> r.source + " " + r.writtenBy + " " + r.version + " " + r.emptyProposal + " " + r.commitNotInSnapshot)
                                .containsExactlyInAnyOrderElementsOf(expected);
            }
        }
        PaxosRollbackReport.ListedRow ten = run.partition(RF3, hex(intKey(10))).rowsListed.stream()
                                             .filter(r -> r.source.startsWith("snapshot")).findFirst().get();
        assertThat(ten.proposalBallot).isEqualTo("d7191240-bf41-11f1-b58b-b5a15fd1fbe1");
        assertThat(ten.mostRecentCommitAt).isEqualTo("d1c368e0-bf41-11f1-9af8-aaf816ecb511");
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.SERIAL)).contains("SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 22 LIMIT 1;\n")
                                                                       .doesNotContain("id = 12 ");
    }

    @Test
    public void readsEachSSTableOnItsOwnAndTheSnapshotWithTheDse6865PaxosRows() throws IOException
    {
        DseNodeFixture node = node();
        List<DseFixtures.PaxosRow> rows = DseFixtures.paxosRows();
        addKeyspace(node, "bbtest", simple(3));
        addTable(node, "bbtest", "t", DseFixtures.PAXOS_COLLECTION_TABLE_ID, List.of(column("id", "int")));
        snapshotSchema(node);

        // the snapshot: DSE's rows written back as DSE wrote them, in DSE's layout of system.paxos
        TableMetadata dsePaxos = paxosMetadata(false);
        List<PartitionUpdate> dse = new ArrayList<>();
        for (DseFixtures.PaxosRow row : rows)
        {
            dse.add(cells(dsePaxos, row.rowKey, row.cfId, micros(row.mostRecentCommitAt), "most_recent_commit_at", row.mostRecentCommitAt,
                          "most_recent_commit", row.mostRecentCommit, "most_recent_commit_version", row.mostRecentCommitVersion));
            if (row.inProgressBallot != null)
                dse.add(promise(dsePaxos, row.rowKey, row.cfId, row.inProgressBallot));
            if (row.proposalBallot != null)
                dse.add(accept(dsePaxos, row.rowKey, row.cfId, row.proposalBallot, row.proposal, row.proposalVersion));
            else if (row.proposalVersion != null)
                dse.add(cells(dsePaxos, row.rowKey, row.cfId, micros(row.mostRecentCommitAt), "proposal_version", row.proposalVersion));
        }
        writeSSTable(paxosSnapshot(node), dsePaxos, BtiFormat.getInstance(), dse);

        // the data directory: a proposal in one sstable, its commit in a later one: each sstable on its own lists the proposal
        TableMetadata paxos = paxosMetadata(true);
        UUID proposal = timeUuid(base);
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), List.of(accept(paxos, intKey(8), RF3, proposal, update(8, 1, HCD_VERSION), HCD_VERSION)));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(),
                     List.of(commit(paxos, intKey(8), RF3, timeUuid(base + 10), update(8, 1, HCD_VERSION), HCD_VERSION)));

        Map<String, String> before = node.fingerprint();
        Run run = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(run.report.sstables).extracting(s -> s.source).containsExactly("data directory", "data directory", "snapshot " + TAG);
        assertThat(run.report.rowsRead).isEqualTo(2 + rows.size());

        // the DSE 6.8.65 rows: the 100 rows of lab.lwt and the 9 conditional batches of bbtest.t are committed; the 9 empty
        // proposals the serial reads of the upgraded node left after an empty commit are open
        List<DseFixtures.PaxosRow> expectedOpen = rows.stream()
                                                      .filter(r -> r.proposalBallot != null &&
                                                                   Ballot.fromUuid(r.proposalBallot).uuidTimestamp() > Ballot.fromUuid(r.mostRecentCommitAt).uuidTimestamp())
                                                      .collect(Collectors.toList());
        assertThat(expectedOpen).hasSize(9).allMatch(r -> r.cfId.equals(DseFixtures.PAXOS_COLLECTION_TABLE_ID));
        List<PaxosRollbackReport.Partition> dseOpen = run.partitions(DseFixtures.PAXOS_COLLECTION_TABLE_ID);
        assertThat(dseOpen).extracting(p -> p.rowKey).containsExactlyInAnyOrderElementsOf(expectedOpen.stream().map(r -> hex(r.rowKey)).collect(Collectors.toList()));
        for (PaxosRollbackReport.Partition partition : dseOpen)
        {
            assertThat(partition.keyspace).isEqualTo("bbtest");
            assertThat(partition.where).isEqualTo("\"id\" = " + ByteBufferUtil.hexToBytes(partition.rowKey).getInt());
            assertThat(only(partition).action).isEqualTo(Action.READ);
            assertThat(partition.rowsListed).hasSize(1);
            PaxosRollbackReport.ListedRow open = partition.rowsListed.get(0);
            assertThat(open.source).isEqualTo("snapshot " + TAG);
            assertThat(open.writtenBy).isEqualTo("DSE");
            assertThat(open.version).isEqualTo(DseFixtures.PAXOS_DSE_6_8_65_VERSION);
            assertThat(open.emptyProposal).isTrue();
        }
        assertThat(run.partitions(DseFixtures.PAXOS_LWT_TABLE_ID)).isEmpty();

        // the proposal, and the commit, which the snapshot does not hold
        PaxosRollbackReport.Partition eight = run.partition(RF3, hex(intKey(8)));
        assertThat(eight.rowsListed).hasSize(2);
        assertThat(eight.rowsListed.get(0).emptyProposal).isFalse();
        assertThat(eight.rowsListed.get(0).mostRecentCommitAt).isNull();
        assertThat(eight.rowsListed.get(1).commitNotInSnapshot).isTrue();
        assertThat(eight.rowsListed.get(1).mostRecentCommitAt).isEqualTo(timeUuid(base + 10).toString());
    }

    /**
     * The {@code system.paxos} sstable DSE 6.9.26 left on the first node of its test cluster ({@link DseFixtures#dse6926PaxosSSTableDirectory()}),
     * in the snapshot as DSE left it: read as DSE's, it holds committed rows only, so no round of it is open (whether its
     * cells, which expire in October 2026, are still live or not). Next to it in the snapshot, two rounds DSE 6.9 left open,
     * tagged 1536 as DSE 6.9 tags them: a proposal accepted and never committed, made of the bytes of one of those commits,
     * and an empty proposal (a round that changed nothing). Decoded with DSE's layout DSE_68, the first is not empty and the
     * second is (read with this software's own layout, both look not empty); both are listed as DSE's and read at the
     * table's serial consistency.
     */
    @Test
    public void readsTheDse6926PaxosSSTableInTheSnapshot() throws IOException
    {
        // the sstables this test writes into the snapshot must not take DSE's generation 4
        generation = 5;
        DseNodeFixture node = node();
        addKeyspace(node, DSE_6_9_26_KEYSPACE, Map.of("class", NTS, "dc1", "3"));
        addTable(node, DSE_6_9_26_KEYSPACE, "lwt", DseFixtures.PAXOS_DSE_6_9_26_LWT_TABLE_ID, List.of(column("id", "int")));
        snapshotSchema(node);

        Files.createDirectories(paxosSnapshot(node));
        for (Path component : DseFixtures.dse6926PaxosSSTableComponents())
            Files.copy(component, paxosSnapshot(node).resolve(component.getFileName()));
        Map<Integer, ByteBuffer> commits = dse6926Commits(paxosSnapshot(node));
        assertThat(commits).hasSize(DseFixtures.PAXOS_DSE_6_9_26_ROWS).containsKeys(0, 99, 9001, 9002, 9003);

        // the open rounds, at later ballots than the commits: the commit of 9001 accepted again and not committed, and an
        // empty proposal for 9002
        TableMetadata dsePaxos = paxosMetadata(false);
        UUID cfId = DseFixtures.PAXOS_DSE_6_9_26_LWT_TABLE_ID;
        UUID proposal = timeUuid(base);
        UUID emptyProposal = timeUuid(base + 10);
        // with the maximum timestamp Long.MIN_VALUE, as the first node of the DSE 6.8.65 test cluster wrote its empty commits
        // (the bytes of the fixture paxos/dse-6.8.65): read with this software's own layout its bytes never look empty,
        // whatever the date
        ByteBuffer empty = dse68EmptyUpdate(cfId, intKey(9002), Long.MIN_VALUE);
        // empty at DSE's layout; at this software's own, the bytes of the maximum timestamp would be read as the key and the flags
        assertThat(PartitionUpdate.PartitionUpdateSerializer.isEmpty(empty.duplicate(), DeserializationHelper.Flag.LOCAL, null, MessagingService.VERSION_DSE_68)).isTrue();
        assertThat(PartitionUpdate.PartitionUpdateSerializer.isEmpty(empty.duplicate(), DeserializationHelper.Flag.LOCAL, null, HCD_VERSION)).isFalse();
        assertThat(PartitionUpdate.PartitionUpdateSerializer.isEmpty(commits.get(9001).duplicate(), DeserializationHelper.Flag.LOCAL, null, MessagingService.VERSION_DSE_68)).isFalse();
        assertThat(PartitionUpdate.PartitionUpdateSerializer.isEmpty(commits.get(9001).duplicate(), DeserializationHelper.Flag.LOCAL, null, HCD_VERSION)).isFalse();
        writeSSTable(paxosSnapshot(node), dsePaxos, BtiFormat.getInstance(),
                     List.of(promise(dsePaxos, intKey(9001), cfId, proposal),
                             accept(dsePaxos, intKey(9001), cfId, proposal, commits.get(9001), DseFixtures.PAXOS_DSE_6_9_26_VERSION),
                             promise(dsePaxos, intKey(9002), cfId, emptyProposal),
                             accept(dsePaxos, intKey(9002), cfId, emptyProposal, empty, DseFixtures.PAXOS_DSE_6_9_26_VERSION)));
        // the data directory: HCD 2.0 committed a round of another table after the upgrade, so system is not restored yet
        TableMetadata paxos = paxosMetadata(true);
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(),
                     List.of(commit(paxos, intKey(8), RF3, timeUuid(base + 10), update(8, 1, HCD_VERSION), HCD_VERSION)));

        Map<String, String> before = node.fingerprint();
        Run run = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(run.report.problems).isEmpty();
        assertThat(run.report.sstables).extracting(s -> s.source).containsExactlyInAnyOrder("data directory", "snapshot " + TAG, "snapshot " + TAG);
        PaxosRollbackReport.SSTable dse = run.report.sstables.stream().filter(s -> s.path.endsWith("bb-4-bti")).findFirst()
                                                             .orElseThrow(() -> new AssertionError("DSE's sstable not read:\n" + run.out));
        assertThat(dse.source).isEqualTo("snapshot " + TAG);
        assertThat(dse.error).isNull();
        assertThat(dse.rowsListed).isZero();
        // the tool counts the rows live at the real clock: all of them before the first cell expires, none after the last
        long now = FBUtilities.nowInSeconds();
        if (now < DseFixtures.PAXOS_DSE_6_9_26_FIRST_EXPIRY - 60)
            assertThat(dse.rows).isEqualTo(DseFixtures.PAXOS_DSE_6_9_26_ROWS);
        else if (now > DseFixtures.PAXOS_DSE_6_9_26_LAST_EXPIRY + 60)
            assertThat(dse.rows).isZero();
        else
            assertThat(dse.rows).isBetween(0L, (long) DseFixtures.PAXOS_DSE_6_9_26_ROWS);
        assertThat(run.report.rowsRead).isEqualTo(3 + dse.rows);

        assertThat(run.partitions(cfId)).extracting(p -> p.rowKey).containsExactlyInAnyOrder(hex(intKey(9001)), hex(intKey(9002)));
        for (int id : new int[]{ 9001, 9002 })
        {
            PaxosRollbackReport.Partition open = run.partition(cfId, hex(intKey(id)));
            assertThat(open.keyspace).isEqualTo(DSE_6_9_26_KEYSPACE);
            assertThat(open.where).isEqualTo("\"id\" = " + id);
            assertThat(open.notes).isEmpty();
            assertThat(only(open).consistency).isEqualTo(PaxosRollback.SERIAL);
            assertThat(only(open).action).isEqualTo(Action.READ);
            assertThat(open.rowsListed).hasSize(1);
            PaxosRollbackReport.ListedRow row = open.rowsListed.get(0);
            assertThat(row.source).isEqualTo("snapshot " + TAG);
            assertThat(row.writtenBy).isEqualTo("DSE");
            assertThat(row.version).isEqualTo(DseFixtures.PAXOS_DSE_6_9_26_VERSION);
            assertThat(row.emptyProposal).isEqualTo(id == 9002);
            assertThat(row.note).isNull();
        }
        // HCD 2.0's commit, which the snapshot does not hold: listed, the restore drops it
        PaxosRollbackReport.Partition committed = run.partition(RF3, hex(intKey(8)));
        assertThat(only(committed).action).isEqualTo(Action.READ);
        assertThat(committed.rowsListed)
        .extracting(r -> r.source + ' ' + r.writtenBy + ' ' + r.commitNotInSnapshot + ' ' + r.proposalBallot)
        .containsExactly("data directory HCD 2.0 true null");
    }

    /**
     * An update of the table {@code cfId} with no row, in the layout of DSE's WRITES version DSE_68 that DSE 6.8 and 6.9
     * store in system.paxos: this software's own layout of it (identical for an empty update) with DSE's maximum timestamp
     * after the table id, which this software cannot write ({@code PartitionUpdate.serializer} refuses DSE_68).
     */
    private static ByteBuffer dse68EmptyUpdate(UUID cfId, ByteBuffer rowKey, long maxTimestamp)
    {
        ByteBuffer own = emptyUpdate(cfId, rowKey, HCD_VERSION);
        ByteBuffer tableId = own.duplicate();
        tableId.limit(tableId.position() + 16);
        ByteBuffer rest = own.duplicate();
        rest.position(rest.position() + 16);
        ByteBuffer dse = ByteBuffer.allocate(own.remaining() + Long.BYTES);
        dse.put(tableId).putLong(maxTimestamp).put(rest).flip();
        return dse;
    }

    /**
     * The {@code most_recent_commit} of each key of DSE 6.9.26's sstable of system.paxos in {@code directory}, read at
     * {@link #DSE_6_9_26_READ_AT}, before its cells expire.
     */
    private static Map<Integer, ByteBuffer> dse6926Commits(Path directory) throws IOException
    {
        TableMetadata dsePaxos = paxosMetadata(false);
        Descriptor descriptor = Descriptor.fromFileWithComponent(new File(directory.resolve("bb-4-bti-Data.db")), false).left;
        SSTableReader reader = SSTableReader.open(null, descriptor, TOCComponent.loadTOC(descriptor, false), TableMetadataRef.forOfflineTools(dsePaxos), false, true);
        Map<Integer, ByteBuffer> commits = new LinkedHashMap<>();
        try (PartitionIterator partitions = UnfilteredPartitionIterators.filter(reader.getScanner(), DSE_6_9_26_READ_AT))
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    Row row = partition.next();
                    assertThat(partition.hasNext()).isFalse();
                    commits.put(ByteBufferUtil.toInt(partition.partitionKey().getKey()),
                                row.getCell(dsePaxos.getColumn(ByteBufferUtil.bytes("most_recent_commit"))).buffer());
                }
            }
        }
        finally
        {
            reader.selfRef().release();
        }
        return commits;
    }

    /**
     * The commits outside the snapshot that the snapshot does not hold, or holds at an earlier ballot: the restore drops
     * them, so they are listed, as the open rounds are.
     */
    @Test
    public void listsTheCommitsTheSnapshotDoesNotHold() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        addKeyspace(node, "rf5", simple(5));
        UUID rf5 = UUID.fromString("13131313-bf41-11f1-9b7d-b57cc343566d");
        addTable(node, "rf5", "t", rf5, List.of(column("id", "int")));
        snapshotSchema(node);
        addPeer(node, 198);
        addPeer(node, 199);
        TableMetadata paxos = paxosMetadata(true);
        UUID c1 = timeUuid(base);
        UUID c2 = timeUuid(base + 10);
        UUID notTime = UUID.fromString("1b6a5b3e-1c2d-4e5f-8a9b-0c1d2e3f4a5b");
        writeSSTable(paxosSnapshot(node), paxos, BtiFormat.getInstance(),
                     List.of(commit(paxos, intKey(1), RF3, c1, update(1, 1, HCD_VERSION), HCD_VERSION),
                             commit(paxos, intKey(2), RF3, c1, update(2, 1, HCD_VERSION), HCD_VERSION),
                             commit(paxos, intKey(3), RF3, c2, update(3, 1, HCD_VERSION), HCD_VERSION),
                             commit(paxos, intKey(5), RF3, c1, update(5, 1, HCD_VERSION), HCD_VERSION)));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(),
                     List.of(// the snapshot's commit: not listed
                             commit(paxos, intKey(1), RF3, c1, update(1, 1, HCD_VERSION), HCD_VERSION),
                             // a later commit than the snapshot's: listed
                             commit(paxos, intKey(2), RF3, c2, update(2, 2, HCD_VERSION), HCD_VERSION),
                             // an earlier commit than the snapshot's: not listed
                             commit(paxos, intKey(3), RF3, c1, update(3, 2, HCD_VERSION), HCD_VERSION),
                             // a commit ballot that is not a time UUID: listed
                             cells(paxos, intKey(4), RF3, micros(c1), "most_recent_commit_at", notTime, "most_recent_commit", update(4, 1, HCD_VERSION),
                                   "most_recent_commit_version", HCD_VERSION),
                             // a commit of the snapshot only (id 5) is not listed
                             commit(paxos, intKey(6), rf5, c2, update(6, 1, HCD_VERSION), HCD_VERSION),
                             // a commit where this node is the whole quorum: listed, no read needed
                             commit(paxos, intKey(7), RF1, c2, update(7, 1, HCD_VERSION), HCD_VERSION)));

        Run run = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(run.report.partitions).extracting(p -> p.keyspace + ' ' + p.where).containsExactly("rf1 \"id\" = 7", "rf3 \"id\" = 2", "rf3 \"id\" = 4", "rf5 \"id\" = 6");
        PaxosRollbackReport.Read single = only(run.partition(RF1, hex(intKey(7))));
        assertThat(single.action).isEqualTo(Action.SKIPPED);
        assertThat(single.reason).endsWith("total replication factor 1: this node is the whole quorum, so no other replica holds a proposal");
        assertThat(run.out).doesNotContain("WARNING");
        PaxosRollbackReport.Partition later = run.partition(RF3, hex(intKey(2)));
        assertThat(only(later).action).isEqualTo(Action.READ);
        assertThat(later.notes).isEmpty();
        assertThat(later.rowsListed).hasSize(1);
        PaxosRollbackReport.ListedRow row = later.rowsListed.get(0);
        assertThat(row.source).isEqualTo("data directory");
        assertThat(row.commitNotInSnapshot).isTrue();
        assertThat(row.mostRecentCommitAt).isEqualTo(c2.toString());
        assertThat(row.proposalBallot).isNull();
        assertThat(row.emptyProposal).isNull();
        assertThat(row.writtenBy).isEqualTo("HCD 2.0");
        assertThat(row.version).isEqualTo(HCD_VERSION);
        assertThat(row.note).isNull();
        assertThat(run.partition(RF3, hex(intKey(4))).rowsListed.get(0).note)
            .isEqualTo("the commit's ballot is not a time UUID, so it cannot be compared with the snapshot's");
        assertThat(only(run.partition(rf5, hex(intKey(6)))).reason).endsWith("total replication factor 5");
        assertThat(run.report.sstables).extracting(s -> s.source + ' ' + s.rows + ' ' + s.rowsListed)
                                       .containsExactly("data directory 6 4", "snapshot " + TAG + " 4 0");
        assertThat(run.out).startsWith("DSE 6 rollback: open Paxos rounds of this node and the commits the restore drops (")
                           .contains(run.report.sstables.get(0).path + " (" + run.report.sstables.get(0).format + ", 6 rows, 4 listed)\n");
        assertThat(run.out).contains("    \"id\" = 2: READ at SERIAL\n      commit in data directory, " + new File(run.report.sstables.get(0).path).name() +
                                     ", written by HCD 2.0 (version " + HCD_VERSION + "): " + c2 + ", which the snapshot does not hold\n");
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.SERIAL)).endsWith("CONSISTENCY SERIAL;\n" +
                                                                                 "SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 2 LIMIT 1;\n" +
                                                                                 "SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 4 LIMIT 1;\n" +
                                                                                 "SELECT \"id\" FROM \"rf5\".\"t\" WHERE \"id\" = 6 LIMIT 1;\n");

        // one node: no read is needed for any of the commits
        node.editPeers(List::clear);
        Run one = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(one.report.result).isEqualTo(PaxosRollbackReport.NO_READ_NEEDED);
        assertThat(one.report.partitions).hasSize(4).allMatch(p -> only(p).action == Action.SKIPPED);
    }

    /**
     * A commit at the timestamp of the snapshot's but of another ballot is not the snapshot's; the commits of a
     * snapshot sstable that cannot be read count as missing; a partition with an open round where this node is the
     * whole quorum cannot be protected, whatever commit it also has.
     */
    @Test
    public void comparesBallotsAsPaxosDoesAndCountsAnUnreadableSnapshotSSTableAsMissing() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        UUID c1 = timeUuid(base);
        UUID sameTimestamp = new UUID(c1.getMostSignificantBits(), c1.getLeastSignificantBits() + 1);
        UUID c2 = timeUuid(base + 10);
        writeSSTable(paxosSnapshot(node), paxos, BtiFormat.getInstance(),
                     List.of(commit(paxos, intKey(1), RF3, c1, update(1, 1, HCD_VERSION), HCD_VERSION),
                             commit(paxos, intKey(2), RF3, sameTimestamp, update(2, 1, HCD_VERSION), HCD_VERSION),
                             commit(paxos, intKey(4), RF3, c2, update(4, 1, HCD_VERSION), HCD_VERSION),
                             commit(paxos, intKey(5), RF3, c1, update(5, 1, HCD_VERSION), HCD_VERSION)));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(),
                     List.of(// another ballot at the timestamp of the snapshot's, either way: listed
                             commit(paxos, intKey(1), RF3, sameTimestamp, update(1, 2, HCD_VERSION), HCD_VERSION),
                             commit(paxos, intKey(2), RF3, c1, update(2, 2, HCD_VERSION), HCD_VERSION),
                             // a ballot of an earlier timestamp, and the same ballot: held
                             commit(paxos, intKey(4), RF3, c1, update(4, 2, HCD_VERSION), HCD_VERSION),
                             commit(paxos, intKey(5), RF3, c1, update(5, 1, HCD_VERSION), HCD_VERSION),
                             // an open round and a commit the snapshot lacks, this node the whole quorum
                             commit(paxos, intKey(3), RF1, c1, update(3, 1, HCD_VERSION), HCD_VERSION),
                             accept(paxos, intKey(3), RF1, c2, update(3, 2, HCD_VERSION), HCD_VERSION)));
        Path json = temporaryFolder.getRoot().toPath().resolve("ballots.json");
        Run run = assertExit(run(node, json), DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.partitions).extracting(p -> p.keyspace + ' ' + p.where)
                                         .containsExactly("rf1 \"id\" = 3", "rf3 \"id\" = 1", "rf3 \"id\" = 2");
        // the rows listed are not all open rounds: the key says so, and the format version tells the change
        assertThat(new String(Files.readAllBytes(json), StandardCharsets.UTF_8)).contains("\"rows_listed\"")
                                                                                .doesNotContain("open_rows");
        assertThat(run.report.formatVersion).isEqualTo(2);
        assertThat(only(run.partition(RF3, hex(intKey(1)))).action).isEqualTo(Action.READ);
        assertThat(only(run.partition(RF1, hex(intKey(3)))).action).isEqualTo(Action.CANNOT_PROTECT);

        // a snapshot sstable that cannot be read: its commits count as missing, and the problem is reported
        DseNodeFixture unreadable = nodeWithEmptyPaxosSnapshot();
        Descriptor snapshot = writeSSTable(paxosSnapshot(unreadable), paxos, BtiFormat.getInstance(),
                                           List.of(commit(paxos, intKey(1), RF3, c1, update(1, 1, HCD_VERSION),
                                                          HCD_VERSION)));
        writeSSTable(paxosDirectory(unreadable), paxos, BtiFormat.getInstance(),
                     List.of(commit(paxos, intKey(1), RF3, c1, update(1, 1, HCD_VERSION), HCD_VERSION)));
        Files.write(snapshot.fileFor(SSTableFormat.Components.DATA).toPath(), new byte[]{ 1, 2, 3 });
        Run unreadableRun = assertExit(run(unreadable), DsePreflight.EXIT_BLOCKED);
        assertThat(unreadableRun.report.result).isEqualTo(PaxosRollbackReport.NEEDS_ATTENTION);
        assertThat(unreadableRun.report.problems).anyMatch(p -> p.startsWith("cannot read " +
                                                                              snapshot.baseFile()));
        assertThat(unreadableRun.report.partitions).extracting(p -> p.keyspace + ' ' + p.where)
                                                   .containsExactly("rf3 \"id\" = 1");
    }

    /**
     * Many partitions listed: the output counts them by table and leaves the reads to the files of --cql, which hold
     * every one; a partition that needs a decision of its own, in no file, is still printed.
     */
    @Test
    public void manyPartitionsAreCountedByTableAndTheirReadsWrittenToFiles() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        int partitions = PaxosRollback.PRINTED_PARTITIONS + 500;
        List<PartitionUpdate> commits = new ArrayList<>();
        for (int id = 0; id < partitions; id++)
            commits.add(commit(paxos, intKey(id), RF3, timeUuid(base), update(id, 1, HCD_VERSION), HCD_VERSION));
        // this node the whole quorum: no read protects the round
        commits.add(accept(paxos, intKey(7), RF1, timeUuid(base), update(7, 1, HCD_VERSION), HCD_VERSION));
        // a keyspace without replicas: handled by hand in every topology
        commits.add(emptyProposal(paxos, NO_REPLICA, intKey(1)));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), commits);

        Run run = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.partitions).hasSize(partitions + 2);
        assertThat(run.out).contains("Partitions listed, counted by table (" + (partitions + 2) + " partitions, " +
                                     "more than " + PaxosRollback.PRINTED_PARTITIONS + "; the JSON report of --json " +
                                     "lists each one):\n")
                           .contains("  rf1.t: CANNOT BE PROTECTED")
                           .contains("  rf3.px: READ at SERIAL: " + partitions + "\n")
                           .contains("Partitions decided one by one, by table (what to do, then the rows " +
                                     "listed):\n")
                           .contains("\n  rf1.t\n")
                           .contains("\n  no_replica.t\n")
                           .contains(partitions + " reads are listed, too many to print: --cql <file> writes them to " +
                                     "files.")
                           .doesNotContain("SELECT ")
                           .doesNotContain("rf3.px\n");
        assertThat(run.out.length()).isLessThan(10_000);

        Path cql = temporaryFolder.getRoot().toPath().resolve("many.cql");
        Run written = assertExit(run(node, "--cql", cql.toString()), DsePreflight.EXIT_BLOCKED);
        assertThat(written.out.length()).isLessThan(10_000);
        List<String> lines = Files.readAllLines(cql);
        assertThat(lines).filteredOn(line -> line.startsWith("SELECT ")).hasSize(partitions);
        assertThat(lines).contains("-- The reads protect the commits this node holds alone only if they were made " +
                                   "at QUORUM or LOCAL_QUORUM: a commit at ONE or ANY may exist on this node only.");
        assertThat(written.out).contains("cqlsh input written to " + cql.toAbsolutePath() + " (" + partitions +
                                         " reads at SERIAL)");

        // two data centers: each partition of rf3 and rf1 needs the serial consistency of its keyspace, which only the
        // counts show; the one without replicas is still printed
        twoDataCentersOfThreeNodes(node);
        Run choose = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(choose.out).contains("  rf3.px: CHOOSE: " + partitions + "\n")
                              .contains("Partitions decided one by one, by table (what to do, then the rows " +
                                        "listed):\n")
                              .contains("\n  no_replica.t\n")
                              .doesNotContain("\n  rf1.t\n")
                              .doesNotContain("rf3.px\n");
        assertThat(choose.out.length()).isLessThan(10_000);
    }

    @Test
    public void listsWhatItCannotTellConservatively() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        UUID commit = timeUuid(base + 100);
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), List.of(
            // a proposal ballot that is not a time UUID, older or not
            cells(paxos, intKey(1), RF3, micros(commit), "proposal_ballot", UUID.fromString("0b6a5b3e-1c2d-4e5f-8a9b-0c1d2e3f4a5b"), "proposal",
                  update(1, 1, HCD_VERSION), "proposal_version", HCD_VERSION, "most_recent_commit_at", commit, "most_recent_commit", update(1, 1, HCD_VERSION),
                  "most_recent_commit_version", HCD_VERSION),
            // a version in DSE's range that is none of DSE 6's
            accept(paxos, intKey(2), RF3, timeUuid(base), update(2, 1, HCD_VERSION), 2048),
            // bytes that are no update
            accept(paxos, intKey(3), RF3, timeUuid(base), ByteBuffer.wrap(new byte[]{ 1, 2, 3 }), HCD_VERSION),
            // a proposal ballot without proposal nor version
            cells(paxos, intKey(4), RF3, micros(commit), "proposal_ballot", commit),
            // a commit ballot that is not a time UUID
            cells(paxos, intKey(5), RF3, micros(commit), "proposal_ballot", commit, "proposal", update(5, 1, HCD_VERSION), "proposal_version", HCD_VERSION,
                  "most_recent_commit_at", UUID.fromString("1b6a5b3e-1c2d-4e5f-8a9b-0c1d2e3f4a5b"), "most_recent_commit", update(5, 1, HCD_VERSION),
                  "most_recent_commit_version", HCD_VERSION)));

        Run run = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(run.partition(RF3, hex(intKey(1))).rowsListed.get(0).note)
            .isEqualTo("a ballot is not a time UUID, so the order of the proposal and the commit is unknown");
        PaxosRollbackReport.ListedRow unknownVersion = run.partition(RF3, hex(intKey(2))).rowsListed.get(0);
        assertThat(unknownVersion.writtenBy).isEqualTo("DSE");
        assertThat(unknownVersion.emptyProposal).isNull();
        assertThat(unknownVersion.note).isEqualTo("proposal_version 2048 is not a known DSE 6 or HCD 2.0 version: whether the proposal is empty is unknown");
        PaxosRollbackReport.ListedRow undecodable = run.partition(RF3, hex(intKey(3))).rowsListed.get(0);
        assertThat(undecodable.emptyProposal).isNull();
        assertThat(undecodable.note).startsWith("the proposal cannot be decoded (").endsWith("): whether it is empty is unknown");
        PaxosRollbackReport.ListedRow missing = run.partition(RF3, hex(intKey(4))).rowsListed.get(0);
        assertThat(missing.writtenBy).isEqualTo("unknown");
        assertThat(missing.note).isEqualTo("the proposal or its version is missing");
        assertThat(run.partition(RF3, hex(intKey(5))).rowsListed.get(0).note)
            .isEqualTo("a ballot is not a time UUID, so the order of the proposal and the commit is unknown");
        assertThat(run.report.partitions).hasSize(5).allMatch(p -> only(p).action == Action.READ);
    }

    @Test
    public void rendersCompositeCollectionTupleAndUdtKeys() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        ByteBuffer composite = CompositeType.build(ByteBufferAccessor.instance, UTF8Type.instance.decompose("it's"), LongType.instance.decompose(7L));
        ByteBuffer tuple = TupleType.buildValue(Int32Type.instance.decompose(1), UTF8Type.instance.decompose("one"));
        ByteBuffer list = ListType.getInstance(Int32Type.instance, false).decompose(List.of(1, 2));
        ByteBuffer udt = CompositeType.build(ByteBufferAccessor.instance, TupleType.buildValue(UTF8Type.instance.decompose("Main St"), Int32Type.instance.decompose(5)),
                                             Int32Type.instance.decompose(9));
        // a varint not in its shortest form: its literal parses to other bytes, so it is written as a blob
        ByteBuffer varint = ByteBuffer.wrap(new byte[]{ 0, 1 });
        // bytes that are not a list: no literal, no blob form for a non-native type
        ByteBuffer badList = ByteBuffer.wrap(new byte[]{ 0, 0, 0, 9 });
        // not UTF-8: blobAsText would refuse it too
        ByteBuffer badText = ByteBuffer.wrap(new byte[]{ (byte) 0xC3, (byte) 0x28 });
        // not a composite of two components
        ByteBuffer badComposite = ByteBuffer.wrap(new byte[]{ 0, 9, 1 });
        UUID unknownTable = UUID.fromString("abababab-bf41-11f1-9b7d-b57cc343566d");
        List<PartitionUpdate> updates = new ArrayList<>();
        for (Object[] entry : new Object[][]{ { composite, COMPOSITE }, { tuple, TUPLE }, { list, LIST }, { udt, UDT }, { varint, VARINT },
                                              { badList, LIST }, { badText, TEXT }, { badComposite, COMPOSITE }, { intKey(1), unknownTable } })
            updates.add(emptyProposal(paxos, (UUID) entry[1], (ByteBuffer) entry[0]));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), updates);

        Run run = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.result).isEqualTo(PaxosRollbackReport.NEEDS_ATTENTION);
        assertThat(run.partition(COMPOSITE, hex(composite)).select).isEqualTo("SELECT \"a\", \"b\" FROM \"rf3\".\"composite\" WHERE \"a\" = 'it''s' AND \"b\" = 7 LIMIT 1;");
        assertThat(run.partition(TUPLE, hex(tuple)).where).isEqualTo("\"k\" = (1, 'one')");
        assertThat(run.partition(LIST, hex(list)).where).isEqualTo("\"k\" = [1, 2]");
        assertThat(run.partition(UDT, hex(udt)).where).isEqualTo("\"u\" = {\"street\": 'Main St', \"zip\": 5} AND \"n\" = 9");
        PaxosRollbackReport.Partition blob = run.partition(VARINT, hex(varint));
        assertThat(blob.where).isEqualTo("\"k\" = blobAsVarint(0x0001)");
        assertThat(blob.notes).containsExactly("the value of k (varint) is written as a blob");
        assertThat(only(blob).action).isEqualTo(Action.READ);

        PaxosRollbackReport.Partition notAList = run.partition(LIST, hex(badList));
        assertThat(notAList.select).isNull();
        assertThat(only(notAList).action).isEqualTo(Action.MANUAL);
        assertThat(only(notAList).reason).isEqualTo("the value 0x00000009 of k (frozen<list<int>>) of rf3.list_key has no CQL literal");
        PaxosRollbackReport.Partition notText = run.partition(TEXT, hex(badText));
        assertThat(notText.where).isNull();
        assertThat(only(notText).action).isEqualTo(Action.MANUAL);
        assertThat(only(notText).reason).startsWith("the value 0xc328 of k (text) of rf3.text_key has no CQL literal");
        PaxosRollbackReport.Partition notComposite = run.partition(COMPOSITE, hex(badComposite));
        assertThat(only(notComposite).action).isEqualTo(Action.MANUAL);
        assertThat(only(notComposite).reason).isEqualTo("row_key 0x000901 is not a composite of the 2 partition key columns of rf3.composite");
        PaxosRollbackReport.Partition unknown = run.partition(unknownTable, hex(intKey(1)));
        assertThat(unknown.keyspace).isNull();
        assertThat(only(unknown).action).isEqualTo(Action.MANUAL);
        assertThat(only(unknown).reason).startsWith("table " + unknownTable + " is in no schema read (data directories, snapshot " + TAG + ")");

        assertThat(PaxosRollback.cql(run.report, PaxosRollback.SERIAL)).contains("SELECT \"k\" FROM \"rf3\".\"varint_key\" WHERE \"k\" = blobAsVarint(0x0001) LIMIT 1;")
                                                                       .contains("SELECT \"u\", \"n\" FROM \"rf3\".\"udt_key\" WHERE \"u\" = {\"street\": 'Main St', \"zip\": 5} AND \"n\" = 9 LIMIT 1;")
                                                                       .doesNotContain("0x00000009")
                                                                       .doesNotContain("text_key");
    }

    /**
     * Words DSE 5.1, 6.8 and 6.9 reserve and this software does not (default, replace, mbean, for, restrict) are
     * quoted in the CQL run on DSE, field names of user types included: every name is quoted, in the user types of
     * maps, tuples, sets and lists, with a null field, and a mixed-case name with a double quote.
     */
    @Test
    public void quotesTheNamesDseReserves() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        UUID reserved = UUID.fromString("13131313-bf41-11f1-9b7d-b57cc343566d");
        addKeyspace(node, "replace", simple(3));
        node.writeRows("system_schema", "types", KEYSPACES_KEY, TYPES_KEY,
                       row("replace", "place").with("field_names", List.of("for", "zip"))
                                               .with("field_types", List.of("text", "int")));
        addTable(node, "replace", "mbean", reserved,
                 List.of(column("default", "int"), column("restrict", "frozen<map<int, frozen<place>>>"),
                         column("Mixed\"Name", "frozen<tuple<int, frozen<place>>>"),
                         column("s", "frozen<set<frozen<place>>>"), column("l", "frozen<list<frozen<place>>>")));
        snapshotSchema(node);
        ByteBuffer place = TupleType.buildValue(UTF8Type.instance.decompose("a"), Int32Type.instance.decompose(5));
        ByteBuffer noZip = TupleType.buildValue(UTF8Type.instance.decompose("b"), (ByteBuffer) null);
        ByteBuffer map = MapType.getInstance(Int32Type.instance, BytesType.instance, false).decompose(Map.of(1, place));
        ByteBuffer tuple = TupleType.buildValue(Int32Type.instance.decompose(3), noZip);
        ByteBuffer set = SetType.getInstance(BytesType.instance, false).decompose(Set.of(place));
        ByteBuffer list = ListType.getInstance(BytesType.instance, false).decompose(List.of(noZip, place));
        ByteBuffer key = CompositeType.build(ByteBufferAccessor.instance, Int32Type.instance.decompose(7), map, tuple,
                                             set, list);
        writeSSTable(paxosDirectory(node), paxosMetadata(true), BtiFormat.getInstance(),
                     List.of(emptyProposal(paxosMetadata(true), reserved, key)));

        Run run = run(node);
        PaxosRollbackReport.Partition partition = run.partition(reserved, hex(key));
        assertThat(partition.select).as(run.out)
                                    .isEqualTo("SELECT \"default\", \"restrict\", \"Mixed\"\"Name\", \"s\", \"l\" " +
                                               "FROM \"replace\".\"mbean\" WHERE \"default\" = 7 " +
                                               "AND \"restrict\" = {1: {\"for\": 'a', \"zip\": 5}} " +
                                               "AND \"Mixed\"\"Name\" = (3, {\"for\": 'b', \"zip\": null}) " +
                                               "AND \"s\" = {{\"for\": 'a', \"zip\": 5}} " +
                                               "AND \"l\" = [{\"for\": 'b', \"zip\": null}, {\"for\": 'a', \"zip\": 5}] " +
                                               "LIMIT 1;");
        assertThat(only(partition).action).isEqualTo(Action.READ);
    }

    // ---- the replication rules ----

    @Test
    public void appliesTheReplicationRules() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        List<PartitionUpdate> updates = new ArrayList<>();
        for (UUID cfId : List.of(RF3, RF2, RF1, DC1_ONLY, LOCAL, EVERYWHERE))
            updates.add(emptyProposal(paxos, cfId, intKey(1)));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), updates);

        Run run = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.result).isEqualTo(PaxosRollbackReport.NEEDS_ATTENTION);
        assertThat(run.reads(RF3, intKey(1))).containsExactly("SERIAL READ");
        PaxosRollbackReport.Read rf2 = only(run.partition(RF2, hex(intKey(1))));
        assertThat(rf2.action).isEqualTo(Action.AFTER_START);
        assertThat(rf2.reason).endsWith("total replication factor 2: no quorum without this node, so the read runs through it once DSE runs, " +
                                        "before another replica is rolled back");
        PaxosRollbackReport.Read rf1 = only(run.partition(RF1, hex(intKey(1))));
        assertThat(rf1.action).isEqualTo(Action.CANNOT_PROTECT);
        assertThat(rf1.reason).endsWith("total replication factor 1: this node is the whole quorum");
        assertThat(run.reads(DC1_ONLY, intKey(1))).containsExactly("SERIAL READ");
        PaxosRollbackReport.Read local = only(run.partition(LOCAL, hex(intKey(1))));
        assertThat(local.action).isEqualTo(Action.SKIPPED);
        assertThat(local.reason).endsWith("the keyspace is local to each node");
        PaxosRollbackReport.Read everywhere = only(run.partition(EVERYWHERE, hex(intKey(1))));
        assertThat(everywhere.action).isEqualTo(Action.READ);
        assertThat(everywhere.reason).startsWith("keyspace everywhere: EverywhereStrategy (3 nodes in the nodes files, 3 in data center dc1)")
                                     .endsWith("total replication factor 3");
        assertThat(run.out).contains("CANNOT BE PROTECTED at SERIAL")
                           .contains("WARNING: some open rounds cannot be protected")
                           .contains("reads listed: 3 at SERIAL, 0 at LOCAL_SERIAL, 1 after DSE starts; 1 need no read, 1 cannot be protected, 0 need " +
                                     "their serial consistency, 0 to handle by hand");
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.SERIAL)).contains("SELECT \"id\" FROM \"rf3\".\"px\" WHERE \"id\" = 1 LIMIT 1;")
                                                                       .contains("SELECT \"id\" FROM \"everywhere\".\"t\" WHERE \"id\" = 1 LIMIT 1;")
                                                                       .doesNotContain("\"rf2\".\"t\"").doesNotContain("\"rf1\".\"t\"").doesNotContain("local_ks");
        assertThat(PaxosRollback.cqlAfterStart(run.report)).endsWith("CONSISTENCY SERIAL;\nSELECT \"id\" FROM \"rf2\".\"t\" WHERE \"id\" = 1 LIMIT 1;\n");

        Run serial = assertExit(run(node, "--serial-consistency", "everywhere=SERIAL"), DsePreflight.EXIT_BLOCKED);
        assertThat(serial.reads(EVERYWHERE, intKey(1))).containsExactly("SERIAL READ");
    }

    /**
     * LOCAL_SERIAL of EverywhereStrategy. Before DSE starts the read runs through another node of this data center, an
     * upgraded one when no DSE node is left there, which counts every replica of the keyspace for LOCAL_QUORUM: it is
     * listed where a quorum of them is up in this data center without this node, whether that node runs DSE or this
     * software. Otherwise it runs through this node once DSE 6 runs on it, which is safe only with an even number of
     * replicas in the data center; with an odd number it is to run by hand through a DSE 6 node of the data center.
     */
    @Test
    public void readsLocalSerialOfEverywhereStrategyAtTheQuorumOfEveryReplicaBeforeDseStarts() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        writeSSTable(paxosDirectory(node), paxosMetadata(true), BtiFormat.getInstance(),
                     List.of(emptyProposal(paxosMetadata(true), EVERYWHERE, intKey(1))));
        String prefix = "keyspace everywhere: EverywhereStrategy (";
        String option = "; --serial-consistency everywhere=LOCAL_SERIAL: an upgraded node's LOCAL_QUORUM counts all ";
        String select = "SELECT \"id\" FROM \"everywhere\".\"t\" WHERE \"id\" = 1 LIMIT 1;";
        String afterStart = ", so the read runs through this node once DSE runs, before another replica is rolled back";

        // one data center of three nodes
        Run oneDataCenter = assertExit(localSerialRun(node), DsePreflight.EXIT_READY);
        PaxosRollbackReport.Read read = only(oneDataCenter.partition(EVERYWHERE, hex(intKey(1))));
        assertThat(read.action).isEqualTo(Action.READ);
        assertThat(read.reason).isEqualTo(prefix + "3 nodes in the nodes files, 3 in data center dc1)" + option +
                                          "3 replicas and needs 2 in data center dc1, and 2 are up without this node");
        assertThat(PaxosRollback.cql(oneDataCenter.report, PaxosRollback.LOCAL_SERIAL)).contains(select);

        // three nodes in dc1 and two in dc2: an upgraded node needs 3 of the 5 in dc1, where 2 are up without this
        // node; through this node once DSE runs, a quorum of 2 of the 3 can miss the other replica of a round
        for (int lastOctet : new int[]{ 198, 199 })
            addPeer(node, lastOctet);
        node.editPeers(peers -> peers.subList(2, 4).forEach(peer -> peer.put("data_center", "dc2")));
        Run odd = assertExit(localSerialRun(node), DsePreflight.EXIT_BLOCKED);
        PaxosRollbackReport.Read manual = only(odd.partition(EVERYWHERE, hex(intKey(1))));
        assertThat(manual.action).isEqualTo(Action.MANUAL);
        assertThat(manual.reason).isEqualTo(prefix + "5 nodes in the nodes files, 3 in data center dc1)" + option +
                                            "5 replicas and needs 3 in data center dc1, and 2 are up without this " +
                                            "node; once DSE runs, a quorum of the 3 replicas with this node can miss " +
                                            "those of a round it took part in: run the read before DSE starts " +
                                            "through a DSE 6 node of data center dc1 (DSE 6 needs 2 of the 3); " +
                                            "without one, the round cannot be protected");
        assertThat(PaxosRollback.cql(odd.report, PaxosRollback.LOCAL_SERIAL)).doesNotContain(select);
        assertThat(PaxosRollback.cqlAfterStart(odd.report)).doesNotContain(select);

        // four nodes in dc1 and two in dc2: an upgraded node needs 4 of the 6 in dc1, where 3 are up without this
        // node; through this node once DSE runs, a quorum of 3 of the 4 meets the others of any round
        addPeer(node, 200);
        Run even = assertExit(localSerialRun(node), DsePreflight.EXIT_READY);
        PaxosRollbackReport.Read four = only(even.partition(EVERYWHERE, hex(intKey(1))));
        assertThat(four.action).isEqualTo(Action.AFTER_START);
        assertThat(four.reason).isEqualTo(prefix + "6 nodes in the nodes files, 4 in data center dc1)" + option +
                                          "6 replicas and needs 4 in data center dc1, and 3 are up without this " +
                                          "node; DSE 6 needs 3 of the 4" + afterStart);
        assertThat(PaxosRollback.cqlAfterStart(even.report)).endsWith("CONSISTENCY LOCAL_SERIAL;\n" + select + '\n');
        assertThat(PaxosRollback.cql(even.report, PaxosRollback.LOCAL_SERIAL)).doesNotContain(select);

        // five nodes in dc1 and two in dc2: 4 of the 7 replicas are up in dc1 without this node
        addPeer(node, 201);
        Run five = assertExit(localSerialRun(node), DsePreflight.EXIT_READY);
        PaxosRollbackReport.Read reachable = only(five.partition(EVERYWHERE, hex(intKey(1))));
        assertThat(PaxosRollback.cql(five.report, PaxosRollback.LOCAL_SERIAL)).contains(select);
        assertThat(PaxosRollback.cqlAfterStart(five.report)).doesNotContain(select);
        assertThat(reachable.action).isEqualTo(Action.READ);
        assertThat(reachable.reason).isEqualTo(prefix + "7 nodes in the nodes files, 5 in data center dc1)" + option +
                                               "7 replicas and needs 4 in data center dc1, and 4 are up without this " +
                                               "node");

        // two nodes in dc1 and five in dc2: DSE 6 needs both replicas of dc1
        node.editPeers(peers -> List.of(1, 4, 5).forEach(i -> peers.get(i).put("data_center", "dc2")));
        Run twoInDc1 = assertExit(localSerialRun(node), DsePreflight.EXIT_READY);
        PaxosRollbackReport.Read two = only(twoInDc1.partition(EVERYWHERE, hex(intKey(1))));
        assertThat(PaxosRollback.cqlAfterStart(twoInDc1.report)).endsWith("CONSISTENCY LOCAL_SERIAL;\n" + select + '\n');
        assertThat(PaxosRollback.cql(twoInDc1.report, PaxosRollback.LOCAL_SERIAL)).doesNotContain(select);
        assertThat(two.action).isEqualTo(Action.AFTER_START);
        assertThat(two.reason).isEqualTo(prefix + "7 nodes in the nodes files, 2 in data center dc1)" + option +
                                         "7 replicas and needs 4 in data center dc1, and 1 is up without this node; " +
                                         "DSE 6 needs 2 of the 2" + afterStart);
    }

    private Run localSerialRun(DseNodeFixture node) throws IOException
    {
        return run(node, "--serial-consistency", "everywhere=LOCAL_SERIAL");
    }

    @Test
    public void countsAReplicationFactorAboveTheNodesAsTheNodes() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        UUID rf4 = UUID.fromString("14141414-bf41-11f1-9b7d-b57cc343566d");
        UUID rf5 = UUID.fromString("15151515-bf41-11f1-9b7d-b57cc343566d");
        addKeyspace(node, "rf4", simple(4));
        addKeyspace(node, "rf5", simple(5));
        addTable(node, "rf4", "t", rf4, List.of(column("id", "int")));
        addTable(node, "rf5", "t", rf5, List.of(column("id", "int")));
        snapshotSchema(node);
        TableMetadata paxos = paxosMetadata(true);
        List<PartitionUpdate> updates = new ArrayList<>();
        for (UUID cfId : List.of(RF3, RF2, DC1_ONLY, rf4, rf5, MULTI))
            updates.add(emptyProposal(paxos, cfId, intKey(1)));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), updates);

        // three nodes: QUORUM of replication factor 4 or 5 is 3, and two replicas are up without this node
        Run three = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(three.reads(RF3, intKey(1))).containsExactly("SERIAL READ");
        assertThat(three.reads(rf4, intKey(1))).containsExactly("SERIAL MANUAL");
        PaxosRollbackReport.Read five = only(three.partition(rf5, hex(intKey(1))));
        assertThat(five.action).isEqualTo(Action.MANUAL);
        assertThat(five.reason).isEqualTo("keyspace rf5: SimpleStrategy, replication factor 5 (3 nodes in the nodes files); every replica is in this node's " +
                                          "data center, so SERIAL and LOCAL_SERIAL are the same quorum: total replication factor 5 on 3 replicas: QUORUM needs 3, " +
                                          "and 2 are up without this node; with an odd number of replicas, a read once DSE runs cannot protect a round");
        assertThat(PaxosRollback.cql(three.report, PaxosRollback.SERIAL)).doesNotContain("\"rf4\".\"t\"").doesNotContain("\"rf5\".\"t\"");

        // a data center without nodes still has replicas in the schema: QUORUM counts them, LOCAL_QUORUM does not
        assertThat(three.reads(MULTI, intKey(1))).containsExactly("null CHOOSE");
        assertThat(only(three.partition(MULTI, hex(intKey(1)))).reason).startsWith("keyspace multi: NetworkTopologyStrategy {dc1=3, dc2=3} (0 nodes in data " +
                                                                                    "center dc2 in the nodes files): SERIAL and LOCAL_SERIAL may be different quorums");
        Run serial = assertExit(run(node, "--serial-consistency", "multi=SERIAL"), DsePreflight.EXIT_BLOCKED);
        assertThat(only(serial.partition(MULTI, hex(intKey(1)))).reason).endsWith("total replication factor 6 on 3 replicas: QUORUM needs 4, and 2 are " +
                                                                                  "up without this node");
        Run localSerial = assertExit(run(node, "--serial-consistency", "multi=LOCAL_SERIAL"), DsePreflight.EXIT_BLOCKED);
        assertThat(localSerial.reads(MULTI, intKey(1))).containsExactly("LOCAL_SERIAL READ");

        // two nodes: replication factor 3 is 2 replicas, and no quorum can be formed without this node
        node.editPeers(peers -> peers.remove(0));
        Run two = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(only(two.partition(rf4, hex(intKey(1)))).reason).endsWith("total replication factor 4 on 2 replicas: QUORUM needs 3, and 2 exist");
        assertThat(PaxosRollback.cqlAfterStart(two.report)).doesNotContain("\"rf4\".\"t\"").doesNotContain("\"rf5\".\"t\"");
        PaxosRollbackReport.Read simple = only(two.partition(RF3, hex(intKey(1))));
        assertThat(simple.action).isEqualTo(Action.AFTER_START);
        assertThat(simple.reason).startsWith("keyspace rf3: SimpleStrategy, replication factor 3 (2 nodes in the nodes files); every replica is in this " +
                                             "node's data center, so SERIAL and LOCAL_SERIAL are the same quorum: total replication factor 2: ");
        PaxosRollbackReport.Read nts = only(two.partition(DC1_ONLY, hex(intKey(1))));
        assertThat(nts.action).isEqualTo(Action.AFTER_START);
        assertThat(nts.reason).startsWith("keyspace dc1_only: NetworkTopologyStrategy {dc1=3} (2 nodes in data center dc1 in the nodes files); ");
        assertThat(only(two.partition(RF2, hex(intKey(1)))).reason).startsWith("keyspace rf2: SimpleStrategy, replication factor 2; ");

        // one node: it is the whole quorum
        node.editPeers(List::clear);
        Run one = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(one.report.partitions).filteredOn(p -> !"multi".equals(p.keyspace)).allMatch(p -> only(p).action == Action.CANNOT_PROTECT);
        assertThat(only(one.partition(RF2, hex(intKey(1)))).reason).startsWith("keyspace rf2: SimpleStrategy, replication factor 2 (1 node in the nodes files); ");
        assertThat(PaxosRollback.cql(one.report, PaxosRollback.SERIAL)).endsWith("-- No read is needed at SERIAL.\n");
    }

    @Test
    public void needsTheSerialConsistencyWhereTheQuorumsDiffer() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        twoDataCentersOfThreeNodes(node);
        TableMetadata paxos = paxosMetadata(true);
        List<PartitionUpdate> updates = new ArrayList<>();
        for (UUID cfId : List.of(MULTI, MULTI_LOCAL1, SIMPLE_MULTI, DC1_ONLY, UNKNOWN_CLASS))
            updates.add(emptyProposal(paxos, cfId, intKey(1)));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), updates);

        // a cluster of two data centers: no read without the serial consistency of the keyspaces whose replicas are in both
        Run run = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.singleDataCenter).isFalse();
        assertThat(run.reads(MULTI, intKey(1))).containsExactly("null CHOOSE");
        assertThat(only(run.partition(MULTI, hex(intKey(1)))).reason)
            .isEqualTo("keyspace multi: NetworkTopologyStrategy {dc1=3, dc2=3}: SERIAL and LOCAL_SERIAL may be different quorums");
        assertThat(run.reads(MULTI_LOCAL1, intKey(1))).containsExactly("null CHOOSE");
        assertThat(run.reads(SIMPLE_MULTI, intKey(1))).containsExactly("null CHOOSE");
        assertThat(only(run.partition(SIMPLE_MULTI, hex(intKey(1)))).reason).contains("the nodes files do not show a single data center");
        assertThat(run.reads(DC1_ONLY, intKey(1))).containsExactly("SERIAL READ");
        assertThat(run.reads(UNKNOWN_CLASS, intKey(1))).containsExactly("null CHOOSE");
        assertThat(only(run.partition(UNKNOWN_CLASS, hex(intKey(1)))).reason).contains("(the replication class com.example.ShardedStrategy is unknown)");
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.SERIAL)).startsWith("-- INCOMPLETE: 4 partitions need a decision. " +
                                                                                    "See the report before running this file.\n")
                                                                        .endsWith("CONSISTENCY SERIAL;\nSELECT \"id\" FROM \"dc1_only\".\"t\" WHERE \"id\" = 1 LIMIT 1;\n");
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.LOCAL_SERIAL)).startsWith("-- INCOMPLETE: 4 partitions need a decision. See " +
                                                                                         "the report before running this file.\n")
                                                                             .endsWith("-- No read is needed at LOCAL_SERIAL.\n");

        // the operator names them: one keyspace at LOCAL_SERIAL, every other at SERIAL
        Path cql = temporaryFolder.getRoot().toPath().resolve("multi");
        Run known = assertExit(run(node, "--serial-consistency", "multi=local_serial", "--serial-consistency", "*=SERIAL", "--cql", cql.toString()),
                               DsePreflight.EXIT_READY);
        assertThat(known.reads(MULTI, intKey(1))).containsExactly("LOCAL_SERIAL READ");
        assertThat(only(known.partition(MULTI, hex(intKey(1)))).reason).contains("--serial-consistency multi=LOCAL_SERIAL").endsWith("replication factor in data center dc1 3");
        assertThat(known.reads(MULTI_LOCAL1, intKey(1))).containsExactly("SERIAL READ");
        assertThat(only(known.partition(MULTI_LOCAL1, hex(intKey(1)))).reason).contains("--serial-consistency *=SERIAL");
        assertThat(known.reads(SIMPLE_MULTI, intKey(1))).containsExactly("SERIAL READ");
        assertThat(known.reads(DC1_ONLY, intKey(1))).containsExactly("SERIAL READ");
        // replicas the tool cannot count: the read is listed all the same
        assertThat(known.reads(UNKNOWN_CLASS, intKey(1))).containsExactly("SERIAL READ");
        assertThat(only(known.partition(UNKNOWN_CLASS, hex(intKey(1)))).reason).endsWith(": the replication class com.example.ShardedStrategy is unknown");
        assertThat(new String(Files.readAllBytes(cql), StandardCharsets.UTF_8)).doesNotContain("INCOMPLETE")
                                                                               .endsWith("CONSISTENCY SERIAL;\n" +
                                                                                         "SELECT \"id\" FROM \"dc1_only\".\"t\" WHERE \"id\" = 1 LIMIT 1;\n" +
                                                                                         "SELECT \"id\" FROM \"multi_local1\".\"t\" WHERE \"id\" = 1 LIMIT 1;\n" +
                                                                                         "SELECT \"id\" FROM \"simple_multi\".\"t\" WHERE \"id\" = 1 LIMIT 1;\n" +
                                                                                         "SELECT \"id\" FROM \"unknown_class\".\"t\" WHERE \"id\" = 1 LIMIT 1;\n");
        assertThat(new String(Files.readAllBytes(cql.resolveSibling("multi-local-serial.cql")), StandardCharsets.UTF_8))
            .contains("Run it through another node of data center dc1, with every other replica of these partitions in that data center up")
            .endsWith("CONSISTENCY LOCAL_SERIAL;\nSELECT \"id\" FROM \"multi\".\"t\" WHERE \"id\" = 1 LIMIT 1;\n");

        // at LOCAL_SERIAL, a local replication factor of 1 cannot be protected
        Run local = assertExit(run(node, "--serial-consistency", "*=LOCAL_SERIAL"), DsePreflight.EXIT_BLOCKED);
        assertThat(local.reads(MULTI_LOCAL1, intKey(1))).containsExactly("LOCAL_SERIAL CANNOT_PROTECT");
        assertThat(local.reads(SIMPLE_MULTI, intKey(1))).containsExactly("LOCAL_SERIAL READ");
        assertThat(PaxosRollback.cql(local.report, PaxosRollback.SERIAL))
            .startsWith("-- NOTE: this file leaves nothing out; the other serial consistency needs attention.\n");
    }

    @Test
    public void checksTheDataCenter() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        twoDataCentersOfThreeNodes(node);
        TableMetadata paxos = paxosMetadata(true);
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, DC1_ONLY, intKey(1)), emptyProposal(paxos, MULTI, intKey(1)),
                                                                                    emptyProposal(paxos, NO_REPLICA, intKey(1))));

        // a data center that contradicts nodes/local: a problem, and the replication that puts no replica there is too
        Run wrong = assertExit(run(node, "--dc", "dc2", "--serial-consistency", "*=LOCAL_SERIAL"), DsePreflight.EXIT_BLOCKED);
        assertThat(wrong.report.dataCenter).isEqualTo("dc2");
        assertThat(wrong.report.dataCenterSource).isEqualTo("--dc");
        assertThat(wrong.report.problems).anyMatch(p -> p.startsWith("--dc dc2 but ") && p.endsWith("/nodes/local records data center dc1"));
        PaxosRollbackReport.Read none = only(wrong.partition(DC1_ONLY, hex(intKey(1))));
        assertThat(none.action).isEqualTo(Action.MANUAL);
        assertThat(none.consistency).isNull();
        assertThat(none.reason).isEqualTo("keyspace dc1_only: NetworkTopologyStrategy {dc1=3}: no replica in data center dc2 (--dc), yet this node holds " +
                                          "Paxos state of it");
        assertThat(wrong.reads(MULTI, intKey(1))).containsExactly("LOCAL_SERIAL READ");
        // the same at SERIAL, and without --serial-consistency
        assertThat(assertExit(run(node, "--dc", "dc2", "--serial-consistency", "*=SERIAL"), DsePreflight.EXIT_BLOCKED).reads(DC1_ONLY, intKey(1)))
            .containsExactly("null MANUAL");
        assertThat(assertExit(run(node, "--dc", "dc2"), DsePreflight.EXIT_BLOCKED).reads(DC1_ONLY, intKey(1))).containsExactly("null MANUAL");
        assertThat(only(wrong.partition(NO_REPLICA, hex(intKey(1)))).reason)
            .isEqualTo("keyspace no_replica: NetworkTopologyStrategy {dc1=0}: no replica, yet this node holds Paxos state of it");

        // a data center nothing knows
        Run unknown = assertExit(run(node, "--dc", "dc9", "--serial-consistency", "*=SERIAL"), DsePreflight.EXIT_BLOCKED);
        assertThat(unknown.report.problems).anyMatch(p -> p.startsWith("data center dc9 (--dc) is neither in the nodes files nor in the replication of any keyspace"));

        // a keyspace named with --serial-consistency that is in no schema
        Run typo = assertExit(run(node, "--serial-consistency", "mutli=SERIAL", "--serial-consistency", "*=SERIAL"), DsePreflight.EXIT_BLOCKED);
        assertThat(typo.report.problems).containsExactly("--serial-consistency names keyspace mutli, which is in no schema read");
        assertThat(typo.reads(DC1_ONLY, intKey(1))).containsExactly("SERIAL READ");
    }

    @Test
    public void takesTheDataCenterFromTheRackdcFileWithoutNodesFiles() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        Files.delete(node.metadata.resolve("nodes").resolve("local"));
        TableMetadata paxos = paxosMetadata(true);
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, RF3, intKey(1)), emptyProposal(paxos, DC1_ONLY, intKey(1)),
                                                                                    emptyProposal(paxos, EVERYWHERE, intKey(1))));

        Run run = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.dataCenter).isEqualTo("dc1");
        assertThat(run.report.dataCenterSource).isEqualTo("cassandra-rackdc.properties");
        assertThat(run.report.singleDataCenter).isNull();
        assertThat(run.reads(RF3, intKey(1))).containsExactly("null CHOOSE");
        assertThat(run.reads(DC1_ONLY, intKey(1))).containsExactly("SERIAL READ");
        assertThat(only(run.partition(DC1_ONLY, hex(intKey(1)))).reason)
        .contains("(the node counts are unknown: a factor above the nodes is not detected)");
        String nodeCountsUnknown = "The nodes files do not tell how many nodes each data center has: the reads take " +
                                   "each replication factor as the replicas they can reach, so a factor above the " +
                                   "nodes is not detected.";
        assertThat(run.out).contains("\n" + nodeCountsUnknown + "\n");
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.SERIAL)).contains("\n-- " + nodeCountsUnknown + "\n" +
                                                                                 "CONSISTENCY SERIAL;\n");
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.LOCAL_SERIAL)).doesNotContain(nodeCountsUnknown);
        assertThat(run.reads(EVERYWHERE, intKey(1))).containsExactly("null CHOOSE");
        assertThat(only(run.partition(EVERYWHERE, hex(intKey(1)))).reason)
        .contains("the nodes files do not tell how many nodes each data center has");

        // the file of the reads after DSE starts says it too: at SERIAL a factor of 2 has no quorum without this node
        DseNodeFixture twoReplicas = nodeWithEmptyPaxosSnapshot();
        Files.delete(twoReplicas.metadata.resolve("nodes").resolve("local"));
        writeSSTable(paxosDirectory(twoReplicas), paxos, BtiFormat.getInstance(),
                     List.of(emptyProposal(paxos, RF2, intKey(1))));
        Run afterStart = assertExit(run(twoReplicas, "--serial-consistency", "rf2=SERIAL"), DsePreflight.EXIT_READY);
        assertThat(afterStart.report.singleDataCenter).isNull();
        assertThat(afterStart.reads(RF2, intKey(1))).containsExactly("SERIAL AFTER_START");
        assertThat(PaxosRollback.cqlAfterStart(afterStart.report)).contains("\n-- " + nodeCountsUnknown + "\n");

        // an absent nodes/peers tells nothing about the other nodes either
        DseNodeFixture noPeers = nodeWithEmptyPaxosSnapshot();
        Files.delete(noPeers.metadata.resolve("nodes").resolve("peers"));
        writeSSTable(paxosDirectory(noPeers), paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, RF3, intKey(1))));
        Run peersAbsent = assertExit(run(noPeers), DsePreflight.EXIT_BLOCKED);
        assertThat(peersAbsent.report.dataCenterSource).endsWith("/nodes/local");
        assertThat(peersAbsent.report.singleDataCenter).isNull();
        assertThat(peersAbsent.reads(RF3, intKey(1))).containsExactly("null CHOOSE");

        // a damaged nodes/peers: the data centers unknown
        DseNodeFixture damaged = nodeWithEmptyPaxosSnapshot();
        Path damagedNodes = damaged.metadata.resolve("nodes");
        Files.write(damagedNodes.resolve("peers"), "not a nodes file".getBytes(StandardCharsets.UTF_8));
        writeSSTable(paxosDirectory(damaged), paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, RF3, intKey(1))));
        Run peersDamaged = assertExit(run(damaged), DsePreflight.EXIT_BLOCKED);
        assertThat(peersDamaged.report.singleDataCenter).isNull();
        assertThat(peersDamaged.report.dataCenterSource).endsWith("/nodes/local");
        assertThat(peersDamaged.reads(RF3, intKey(1))).containsExactly("null CHOOSE");
        assertThat(peersDamaged.report.problems).hasSize(1);
        assertThat(peersDamaged.report.problems.get(0)).startsWith("cannot read nodes/peers: ")
                                                       .doesNotContain(": null (")
                                                       .endsWith(" (" + damagedNodes + ")" + DATA_CENTERS_UNKNOWN);

        // a damaged nodes/local beside a good nodes/peers: one problem, the data centers unknown
        DseNodeFixture damagedLocal = nodeWithEmptyPaxosSnapshot();
        Path localNodes = damagedLocal.metadata.resolve("nodes");
        Files.write(localNodes.resolve("local"), "not a nodes file".getBytes(StandardCharsets.UTF_8));
        writeSSTable(paxosDirectory(damagedLocal), paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, RF3, intKey(1))));
        Run localDamaged = assertExit(run(damagedLocal), DsePreflight.EXIT_BLOCKED);
        assertThat(localDamaged.report.singleDataCenter).isNull();
        assertThat(localDamaged.reads(RF3, intKey(1))).containsExactly("null CHOOSE");
        assertThat(localDamaged.report.problems).hasSize(1);
        assertThat(localDamaged.report.problems.get(0)).startsWith("cannot read nodes/local: ")
                                                       .doesNotContain(": null (")
                                                       .endsWith(" (" + localNodes + ")" + DATA_CENTERS_UNKNOWN);

        // both damaged: one problem each, nodes/local first
        Files.write(localNodes.resolve("peers"), "not a nodes file".getBytes(StandardCharsets.UTF_8));
        Run bothDamaged = assertExit(run(damagedLocal), DsePreflight.EXIT_BLOCKED);
        assertThat(bothDamaged.report.problems).hasSize(2);
        assertThat(bothDamaged.report.problems.get(0)).startsWith("cannot read nodes/local: ")
                                                      .endsWith(" (" + localNodes + ")" + DATA_CENTERS_UNKNOWN);
        assertThat(bothDamaged.report.problems.get(1)).startsWith("cannot read nodes/peers: ")
                                                      .endsWith(" (" + localNodes + ")" + DATA_CENTERS_UNKNOWN);

        // no data center at all
        Files.delete(node.conf.resolve("cassandra-rackdc.properties"));
        Run unknown = assertExit(run(node, "--serial-consistency", "*=LOCAL_SERIAL"), DsePreflight.EXIT_BLOCKED);
        assertThat(unknown.report.dataCenter).isNull();
        assertThat(unknown.report.problems).hasSize(1);
        assertThat(unknown.report.problems.get(0)).startsWith(UNKNOWN_DATA_CENTER + " (cannot read cassandra-rackdc.properties ");
        assertThat(only(unknown.partition(DC1_ONLY, hex(intKey(1)))).reason).endsWith("this node's data center is unknown");
        assertThat(unknown.reads(DC1_ONLY, intKey(1))).containsExactly("LOCAL_SERIAL READ");
        assertThat(PaxosRollback.cql(unknown.report, PaxosRollback.LOCAL_SERIAL)).contains("another node of data center <this node's data center>");
    }

    // ---- inputs ----

    @Test
    public void readsTheSchemaOfTheSnapshotAlone() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        // the schema sstables of the data directory are gone: the snapshot's describe the tables
        try (Stream<Path> tables = Files.list(node.data.resolve("system_schema")))
        {
            for (Path table : (Iterable<Path>) tables::iterator)
                try (Stream<Path> files = Files.list(table))
                {
                    for (Path file : (Iterable<Path>) files::iterator)
                        if (Files.isRegularFile(file))
                            Files.delete(file);
                }
        }
        TableMetadata paxos = paxosMetadata(true);
        Descriptor descriptor = writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(),
                                             List.of(accept(paxos, intKey(4), RF3, timeUuid(base), update(4, 1, HCD_VERSION), HCD_VERSION)));
        // without the components a reader may write when they are missing, which a read-only run must not write
        Files.delete(descriptor.fileFor(BtiFormat.Components.FILTER).toPath());
        Files.delete(descriptor.fileFor(BtiFormat.Components.TOC).toPath());

        Map<String, String> before = node.fingerprint();
        Run run = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(run.report.schemas).containsExactly("snapshot " + TAG);
        assertThat(run.report.problems).isEmpty();
        assertThat(run.report.sstables).hasSize(1);
        assertThat(run.report.sstables.get(0).source).isEqualTo("data directory");
        assertThat(run.partition(RF3, hex(intKey(4))).where).isEqualTo("\"id\" = 4");
    }

    /**
     * An sstable of the big format is never opened, as opening it loads its summary, which deletes a Summary.db it cannot
     * load: a system.paxos sstable of the big format is a problem of the report, a schema of the big format is not read,
     * and the files of the node stay as they are. Neither DSE 6 nor HCD 2.0 in DSE_6 mode writes the big format, and a
     * node being rolled back cannot rewrite it, so no text names upgradesstables.
     */
    @Test
    public void opensNoSSTableOfTheBigFormatAndLeavesItsFilesAsTheyAre() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        Descriptor big = writeSSTable(paxosDirectory(node), paxos, BigFormat.getInstance(),
                                      List.of(accept(paxos, intKey(4), RF3, timeUuid(base), update(4, 1, HCD_VERSION), HCD_VERSION)));
        Path summary = big.fileFor(BigFormat.Components.SUMMARY).toPath();
        unloadableSummary(summary);
        assertThat(summaryLeftByOpening(big, paxos, summary)).as("whether opening a copy of the sstable leaves its Summary.db").isFalse();

        Map<String, String> before = node.fingerprint();
        Run run = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        String refused = big.baseFile() + " is in the big format, which this tool does not read";
        assertThat(run.report.problems).containsExactly("cannot read " + big.baseFile() + " (java.io.IOException: " + refused + ')');
        assertThat(run.report.sstables).hasSize(1);
        assertThat(run.report.sstables.get(0).format).startsWith("big ");
        assertThat(run.report.sstables.get(0).error).isEqualTo("java.io.IOException: " + refused);
        assertThat(run.out + run.err).doesNotContain("upgradesstables");

        // a schema of the big format in the data directory: the snapshot's describes the tables alone
        node.writeRows(BigFormat.getInstance(), "system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("big_written").with("durable_writes", true).with("replication", simple(3)));
        unloadableSummary(onlyBigSummary(node.data.resolve("system_schema")));
        Map<String, String> beforeSchema = node.fingerprint();
        Run schema = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(beforeSchema);
        assertThat(schema.report.schemas).containsExactly("snapshot " + TAG);
        assertThat(schema.report.problems).hasSize(2);
        assertThat(schema.report.problems.get(1)).startsWith("cannot read " + big.baseFile());
        assertThat(schema.report.problems.get(0)).startsWith("cannot read system_schema of the data directories (java.io.IOException: ")
                                                 .contains(" is in the big format, which this tool does not read")
                                                 .endsWith("): the tables are taken from the schema of the snapshot " + TAG + " alone");
        assertThat(schema.out + schema.err).doesNotContain("upgradesstables");

        // the same sstable in the snapshot too, as the snapshot links it: no schema can be read
        snapshotSchema(node);
        Map<String, String> beforeNone = node.fingerprint();
        Run none = assertExit(run(node), DsePreflight.EXIT_ERROR);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(beforeNone);
        assertThat(none.err).contains("cannot read system_schema in the data directories ")
                            .contains("cannot read system_schema of the data directories (java.io.IOException: ")
                            .contains("cannot read system_schema of the snapshot " + TAG + " (java.io.IOException: ")
                            .contains(" is in the big format, which this tool does not read")
                            .doesNotContain("upgradesstables");
    }

    /** Makes a Summary.db of the big format one that cannot be loaded: its minimum index interval is not the table's. */
    private static void unloadableSummary(Path summary) throws IOException
    {
        byte[] bytes = Files.readAllBytes(summary);
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        buffer.putInt(0, buffer.getInt(0) + 1);
        Files.write(summary, bytes);
    }

    /** Opens a copy of a big sstable offline, as the reader would, and returns whether the copy of its Summary.db is left. */
    private boolean summaryLeftByOpening(Descriptor descriptor, TableMetadata metadata, Path summary) throws IOException
    {
        Path copy = Files.createDirectories(temporaryFolder.newFolder().toPath().resolve("system").resolve(PAXOS_DIRECTORY));
        try (Stream<Path> files = Files.list(summary.getParent()))
        {
            for (Path file : (Iterable<Path>) files::iterator)
                if (file.getFileName().toString().startsWith(descriptor.baseFile().name()))
                    Files.copy(file, copy.resolve(file.getFileName()));
        }
        Descriptor copied = new Descriptor(new File(copy), descriptor.ksname, descriptor.cfname, descriptor.id, descriptor.version.format);
        SSTableReader reader = SSTableReader.open(null, copied, TOCComponent.loadTOC(copied, false), TableMetadataRef.forOfflineTools(metadata), false, true);
        reader.selfRef().release();
        return Files.exists(copy.resolve(summary.getFileName()));
    }

    /** The one Summary.db of the big format in the table directories of a keyspace directory, snapshots left out. */
    private static Path onlyBigSummary(Path keyspaceDirectory) throws IOException
    {
        try (Stream<Path> files = Files.walk(keyspaceDirectory, 2))
        {
            List<Path> summaries = files.filter(f -> f.getFileName().toString().endsWith("-big-Summary.db")).collect(Collectors.toList());
            assertThat(summaries).hasSize(1);
            return summaries.get(0);
        }
    }

    /**
     * A data directory without system.paxos is a problem even when another one has it: absent, its system directory not
     * listable, or without a directory of system.paxos, its open rounds would be missed.
     */
    @Test
    public void reportsEveryDataDirectoryWithoutPaxosState() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        writeSSTable(paxosDirectory(node), paxosMetadata(true), BtiFormat.getInstance(), List.of(emptyProposal(paxosMetadata(true), RF3, intKey(1))));
        Path absent = node.root.resolve("absent");
        Path noSystem = Files.createDirectories(node.root.resolve("no-system"));
        Path noPaxos = Files.createDirectories(node.root.resolve("no-paxos").resolve("system").resolve("batches-919a4bc57a333573b03e13fc3f68b465")).getParent().getParent();
        Map<String, String> before = node.fingerprint();
        Run run = assertExit(run(node, "--data-dir", node.data.toString(), "--data-dir", absent.toString(), "--data-dir", noSystem.toString(),
                                 "--data-dir", noPaxos.toString()), DsePreflight.EXIT_BLOCKED);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(run.report.result).isEqualTo(PaxosRollbackReport.NEEDS_ATTENTION);
        assertThat(run.report.problems).containsExactly("no system/paxos-<id> in the data directories " + absent + " (not a directory), " +
                                                        noSystem + " (no system directory), " + noPaxos + " (no system/paxos-<id>): their Paxos state " +
                                                        "was not read");
        assertThat(run.reads(RF3, intKey(1))).containsExactly("SERIAL READ");

        // one of them
        Run one = assertExit(run(node, "--data-dir", node.data.toString(), "--data-dir", absent.toString()), DsePreflight.EXIT_BLOCKED);
        assertThat(one.report.problems).containsExactly("no system/paxos-<id> in the data directories " + absent + " (not a directory): " +
                                                        "their Paxos state was not read");
    }

    /** A data directory whose system directory cannot be listed is a problem too; not run where permissions do not apply (root). */
    @Test
    public void reportsADataDirectoryThatCannotBeListed() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        writeSSTable(paxosDirectory(node), paxosMetadata(true), BtiFormat.getInstance(), List.of(emptyProposal(paxosMetadata(true), RF3, intKey(1))));
        Path system = Files.createDirectories(node.root.resolve("unlistable").resolve("system"));
        Map<String, String> before = node.fingerprint();
        system.toFile().setReadable(false);
        try
        {
            Assume.assumeFalse("the directory is still readable", Files.isReadable(system));
            Run run = assertExit(run(node, "--data-dir", node.data.toString(), "--data-dir", system.getParent().toString()), DsePreflight.EXIT_BLOCKED);
            assertThat(run.report.problems).containsExactly("no system/paxos-<id> in the data directories " + system.getParent() +
                                                            " (its system directory cannot be listed): their Paxos state was not read");
        }
        finally
        {
            system.toFile().setReadable(true);
        }
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
    }

    /** A data center nothing names is a problem, with why cassandra-rackdc.properties cannot be read when it cannot. */
    @Test
    public void reportsAnUnknownDataCenter() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        Path nodes = node.metadata.resolve("nodes");
        Files.delete(nodes.resolve("local"));
        Files.delete(nodes.resolve("peers"));
        Path rackdc = node.root.resolve("absent.properties");
        Run run = assertExit(run(node, "--rackdc", rackdc.toString()), DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.dataCenter).isNull();
        assertThat(run.report.problems).hasSize(1);
        assertThat(run.report.problems.get(0)).startsWith(UNKNOWN_DATA_CENTER + " (cannot read cassandra-rackdc.properties " +
                                                          rackdc + " (")
                                              .endsWith("))");
        // the data center given: no problem
        Run given = assertExit(run(node, "--rackdc", rackdc.toString(), "--dc", "dc1"), DsePreflight.EXIT_READY);
        assertThat(given.report.problems).isEmpty();

        // a readable file without dc: the LOCAL_SERIAL read is listed, yet the run needs attention
        Path noDc = node.root.resolve("no-dc.properties");
        Files.write(noDc, "rack=rack1\n".getBytes(StandardCharsets.UTF_8));
        TableMetadata paxos = paxosMetadata(true);
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, RF3, intKey(1))));
        Run withoutDc = assertExit(run(node, "--rackdc", noDc.toString(), "--serial-consistency", "*=LOCAL_SERIAL"), DsePreflight.EXIT_BLOCKED);
        assertThat(withoutDc.report.result).isEqualTo(PaxosRollbackReport.NEEDS_ATTENTION);
        assertThat(withoutDc.report.problems).containsExactly(UNKNOWN_DATA_CENTER);
        assertThat(withoutDc.reads(RF3, intKey(1))).containsExactly("LOCAL_SERIAL READ");
    }

    /** An unreadable cassandra.yaml is a problem when DSE's default directories are assumed in its place. */
    @Test
    public void reportsAnUnreadableCassandraYaml() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        writeSSTable(paxosDirectory(node), paxosMetadata(true), BtiFormat.getInstance(), List.of(emptyProposal(paxosMetadata(true), RF3, intKey(1))));
        Path yaml = node.root.resolve("absent.yaml");
        // with every directory given, nothing is assumed
        Run given = assertExit(run(node, "--cassandra-yaml", yaml.toString(), "--data-dir", node.data.toString(), "--metadata-dir", node.metadata.toString()),
                               DsePreflight.EXIT_READY);
        assertThat(given.report.problems).isEmpty();
        // the default directories of DSE are those of the machine: the runs that assume them only where they do not exist
        Assume.assumeFalse("/var/lib/cassandra exists", Files.exists(Path.of("/var/lib/cassandra")));
        Run run = assertExit(run(node, "--cassandra-yaml", yaml.toString(), "--data-dir", node.data.toString(), "--dc", "dc1"), DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.problems).hasSize(1);
        assertThat(run.report.problems.get(0)).startsWith("cannot read cassandra.yaml " + yaml + " (")
                                              .endsWith("): DSE's defaults are assumed (metadata_directory: /var/lib/cassandra/metadata)");
        // the default data directory holds no snapshot
        Run noSnapshot = assertExit(run(node, "--cassandra-yaml", yaml.toString(), "--metadata-dir", node.metadata.toString()), DsePreflight.EXIT_ERROR);
        assertThat(noSnapshot.err).contains("no pre-hcd-<timestamp> snapshot of the system or system_schema tables in the data directories [/var/lib/cassandra/data]");
    }

    /**
     * A proposal no later than its commit is open again for DSE once the commit has expired, when the commit expires first:
     * listed when that happens within the margin of the run; a proposal whose version is below 4.0 is written by an unknown
     * software and not decoded.
     */
    @Test
    public void listsAProposalWhoseCommitExpiresFirst() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        UUID proposal = timeUuid(base);
        UUID commit = timeUuid(base + 10);
        int soon = (int) TimeUnit.HOURS.toSeconds(3);
        List<PartitionUpdate> updates = new ArrayList<>();
        // 1: the commit expires in 3 hours, the proposal in 10 days: listed
        updates.add(cells(paxos, intKey(1), RF3, micros(proposal), TTL, "proposal_ballot", proposal, "proposal", update(1, 1, HCD_VERSION), "proposal_version", HCD_VERSION));
        updates.add(cells(paxos, intKey(1), RF3, micros(commit), soon, "most_recent_commit_at", commit, "most_recent_commit", update(1, 2, HCD_VERSION),
                          "most_recent_commit_version", HCD_VERSION));
        // 2: the commit expires in 10 days, the proposal in 3 hours: not listed
        updates.add(cells(paxos, intKey(2), RF3, micros(proposal), soon, "proposal_ballot", proposal, "proposal", update(2, 1, HCD_VERSION), "proposal_version", HCD_VERSION));
        updates.add(cells(paxos, intKey(2), RF3, micros(commit), TTL, "most_recent_commit_at", commit, "most_recent_commit", update(2, 2, HCD_VERSION),
                          "most_recent_commit_version", HCD_VERSION));
        // 3: the commit expires first, but beyond the margin: not listed
        int later = (int) (PaxosRollback.COMMIT_EXPIRY_MARGIN_SECONDS + TimeUnit.HOURS.toSeconds(1));
        updates.add(cells(paxos, intKey(3), RF3, micros(proposal), TTL, "proposal_ballot", proposal, "proposal", update(3, 1, HCD_VERSION), "proposal_version", HCD_VERSION));
        updates.add(cells(paxos, intKey(3), RF3, micros(commit), later, "most_recent_commit_at", commit, "most_recent_commit", update(3, 2, HCD_VERSION),
                          "most_recent_commit_version", HCD_VERSION));
        // 4: the commit never expires: not listed
        updates.add(cells(paxos, intKey(4), RF3, micros(proposal), TTL, "proposal_ballot", proposal, "proposal", update(4, 1, HCD_VERSION), "proposal_version", HCD_VERSION));
        updates.add(cells(paxos, intKey(4), RF3, micros(commit), (Integer) null, "most_recent_commit_at", commit, "most_recent_commit", update(4, 2, HCD_VERSION),
                          "most_recent_commit_version", HCD_VERSION));
        // 5: an open proposal of a version below 4.0, after a commit of HCD 2.0
        updates.add(cells(paxos, intKey(5), RF3, micros(proposal), TTL, "most_recent_commit_at", proposal, "most_recent_commit", update(5, 1, HCD_VERSION),
                          "most_recent_commit_version", HCD_VERSION));
        updates.add(cells(paxos, intKey(5), RF3, micros(commit), TTL, "proposal_ballot", commit, "proposal", update(5, 2, HCD_VERSION), "proposal_version", 11));
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), updates);
        // the snapshot holds the same commits: only the open rounds are listed
        writeSSTable(paxosSnapshot(node), paxos, BtiFormat.getInstance(), updates);

        Run run = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(run.report.partitions).extracting(p -> p.where).containsExactly("\"id\" = 1", "\"id\" = 5");
        PaxosRollbackReport.ListedRow expiring = run.partition(RF3, hex(intKey(1))).rowsListed.get(0);
        assertThat(expiring.note).startsWith("the later commit expires at ").endsWith(", before the proposal");
        assertThat(expiring.writtenBy).isEqualTo("HCD 2.0");
        PaxosRollbackReport.ListedRow old = run.partition(RF3, hex(intKey(5))).rowsListed.get(0);
        assertThat(old.writtenBy).isEqualTo("unknown");
        assertThat(old.emptyProposal).isNull();
        assertThat(old.note).isEqualTo("proposal_version 11 is not a known DSE 6 or HCD 2.0 version: whether the proposal is empty is unknown");
        String validity = "Run the tool again if DSE does not start before " + run.report.validUntil + '.';
        assertThat(Instant.parse(run.report.validUntil)).isAfter(FBUtilities.now().plus(23, ChronoUnit.HOURS)).isBefore(FBUtilities.now().plus(25, ChronoUnit.HOURS));
        assertThat(run.out).contains(validity);
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.SERIAL)).contains("\n-- " + validity + "\n");
        assertThat(PaxosRollback.cql(run.report, PaxosRollback.LOCAL_SERIAL)).contains("\n-- " + validity + "\n");
    }

    @Test
    public void reportsTheSSTablesItCannotRead() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        Descriptor corrupt = writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, RF3, intKey(1))));
        Path data = corrupt.fileFor(BtiFormat.Components.DATA).toPath();
        byte[] garbage = new byte[(int) Files.size(data)];
        Arrays.fill(garbage, (byte) 0x5a);
        Files.write(data, garbage);
        Run run = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.result).isEqualTo(PaxosRollbackReport.NEEDS_ATTENTION);
        assertThat(run.report.sstables).extracting(s -> s.error == null).containsExactly(false);
        assertThat(run.report.problems).hasSize(1);
        assertThat(run.report.problems.get(0)).startsWith("cannot read " + corrupt.baseFile() + " (");
        assertThat(run.report.directories).extracting(d -> d.source + ' ' + d.sstables + ' ' + d.rows)
                                          .containsExactly("data directory 1 0", "snapshot " + TAG + " 0 0");
        assertThat(run.out).contains("  PROBLEM: cannot read ")
                           .contains("  data directory: " + paxosDirectory(node) + " (1 sstable, 0 rows)\n");
    }

    @Test
    public void noReadIsNeededForALocalKeyspace() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        TableMetadata paxos = paxosMetadata(true);
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, LOCAL, intKey(1)), emptyProposal(paxos, LOCAL, intKey(2))));
        Run run = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(run.report.result).isEqualTo(PaxosRollbackReport.NO_READ_NEEDED);
        assertThat(run.report.partitions).hasSize(2).allMatch(p -> only(p).action == Action.SKIPPED);
        assertThat(run.out).contains("Result: NO_READ_NEEDED (2 partitions listed; reads listed: 0 at SERIAL, 0 at LOCAL_SERIAL, 0 after DSE starts; 2 need no read");
    }

    /**
     * A total replication factor of 2 at SERIAL, or a local one of 2 at LOCAL_SERIAL: no quorum can be formed while this
     * node is down, so the reads are written apart, to run through this node once DSE runs on it.
     */
    @Test
    public void listsTheReadsOfReplicationFactor2ForAfterDseStarts() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        twoDataCentersOfThreeNodes(node);
        addKeyspace(node, "local2", Map.of("class", NTS, "dc1", "2", "dc2", "3"));
        UUID local2 = UUID.fromString("14141414-bf41-11f1-9b7d-b57cc343566d");
        addTable(node, "local2", "t", local2, List.of(column("id", "int")));
        snapshotSchema(node);
        TableMetadata paxos = paxosMetadata(true);
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(),
                     List.of(emptyProposal(paxos, RF2, intKey(1)), emptyProposal(paxos, RF2, intKey(2)), emptyProposal(paxos, local2, intKey(3)),
                             emptyProposal(paxos, MULTI, intKey(4))));

        Path cql = temporaryFolder.getRoot().toPath().resolve("reads.cql");
        Run run = assertExit(run(node, "--serial-consistency", "rf2=SERIAL", "--serial-consistency", "*=LOCAL_SERIAL", "--cql", cql.toString()),
                             DsePreflight.EXIT_READY);
        assertThat(run.report.result).isEqualTo(PaxosRollbackReport.READS_LISTED);
        assertThat(run.reads(RF2, intKey(1))).containsExactly("SERIAL AFTER_START");
        assertThat(run.reads(local2, intKey(3))).containsExactly("LOCAL_SERIAL AFTER_START");
        assertThat(only(run.partition(local2, hex(intKey(3)))).reason).endsWith("replication factor in data center dc1 2: no quorum without this node, so " +
                                                                                "the read runs through it once DSE runs, before another replica is rolled " +
                                                                                "back");
        assertThat(run.reads(MULTI, intKey(4))).containsExactly("LOCAL_SERIAL READ");

        Path afterStart = temporaryFolder.getRoot().toPath().resolve("reads-after-start.cql");
        String text = new String(Files.readAllBytes(afterStart), StandardCharsets.UTF_8);
        assertThat(text).isEqualTo(PaxosRollback.cqlAfterStart(run.report))
                        .contains("-- Run it through this node once DSE runs on it")
                        .contains("another replica of these keyspaces is rolled back")
                        .endsWith("CONSISTENCY SERIAL;\n" +
                                  "SELECT \"id\" FROM \"rf2\".\"t\" WHERE \"id\" = 1 LIMIT 1;\n" +
                                  "SELECT \"id\" FROM \"rf2\".\"t\" WHERE \"id\" = 2 LIMIT 1;\n" +
                                  "CONSISTENCY LOCAL_SERIAL;\n" +
                                  "SELECT \"id\" FROM \"local2\".\"t\" WHERE \"id\" = 3 LIMIT 1;\n");
        assertThat(run.report.cqlAfterStartFile).isEqualTo(afterStart.toAbsolutePath().toString());
        // the reads before DSE starts leave them out
        assertThat(new String(Files.readAllBytes(cql), StandardCharsets.UTF_8)).endsWith("-- No read is needed at SERIAL.\n");
        assertThat(new String(Files.readAllBytes(cql.resolveSibling("reads-local-serial.cql")), StandardCharsets.UTF_8))
            .endsWith("CONSISTENCY LOCAL_SERIAL;\nSELECT \"id\" FROM \"multi\".\"t\" WHERE \"id\" = 4 LIMIT 1;\n");
        assertThat(run.out).contains("reads listed: 0 at SERIAL, 1 at LOCAL_SERIAL, 3 after DSE starts; 0 need no read")
                           .contains("cqlsh input written to " + afterStart.toAbsolutePath() + " (3 reads, through " +
                                     "this node): run it once DSE runs on this node, before another replica of its " +
                                     "keyspaces is rolled back.");
    }

    @Test
    public void nothingToReadWithoutAnOpenRound() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        Run run = assertExit(run(node), DsePreflight.EXIT_READY);
        assertThat(run.report.result).isEqualTo(PaxosRollbackReport.NOTHING_TO_READ);
        assertThat(run.report.partitions).isEmpty();
        assertThat(run.report.cqlFile).isNull();
        assertThat(run.report.cqlLocalSerialFile).isNull();
        assertThat(run.out).contains("-- No read is needed at SERIAL.").contains("-- No read is needed at LOCAL_SERIAL.");
        // an empty snapshot of system.paxos is DSE without Paxos state when it was taken: listed, not a problem
        assertThat(run.out).contains("system.paxos directories read:\n" +
                                     "  data directory: " + paxosDirectory(node) + " (0 sstables, 0 rows)\n" +
                                     "  snapshot " + TAG + ": " + paxosSnapshot(node) + " (0 sstables, 0 rows)\n" +
                                     "system.paxos sstables read, each on its own (0 rows):\n  none\n");
    }

    @Test
    public void reportsTheRequiredInputsThatAreMissing() throws IOException
    {
        // the snapshot of the schema but none of system.paxos
        DseNodeFixture node = node();
        Files.createDirectories(paxosDirectory(node));
        Run noSnapshot = assertExit(run(node), DsePreflight.EXIT_BLOCKED);
        assertThat(noSnapshot.report.problems).containsExactly("the snapshot " + TAG + " has no system/paxos-<id>/snapshots/" + TAG +
                                                               ": its Paxos state was not read");

        // no system.paxos at all in the data directories
        DseNodeFixture empty = node();
        Run noPaxos = assertExit(run(empty), DsePreflight.EXIT_BLOCKED);
        assertThat(noPaxos.report.problems).hasSize(1);
        assertThat(noPaxos.report.problems.get(0)).startsWith("no system/paxos-<id> in the data directories")
                                                  .endsWith(": nothing was read");
        assertThat(noPaxos.out).contains("system.paxos directories read:\n  none\n");
    }

    @Test
    public void refusesWhatIsNotARollbackOfThisNode() throws IOException
    {
        DseNodeFixture node = node();
        // no pre-hcd snapshot at all
        Path moved = temporaryFolder.newFolder("moved").toPath();
        try (Stream<Path> tables = Files.list(node.data.resolve("system_schema")))
        {
            for (Path table : (Iterable<Path>) tables::iterator)
                Files.move(table.resolve("snapshots"), moved.resolve(table.getFileName()));
        }
        Run none = assertExit(run(node), DsePreflight.EXIT_ERROR);
        assertThat(none.err).contains("no pre-hcd-<timestamp> snapshot of the system or system_schema tables in the data directories")
                            .contains("pass --snapshot <tag>, or --data-dir");

        // two of them
        Files.createDirectories(paxosSnapshot(node));
        Files.createDirectories(paxosDirectory(node).resolve("snapshots").resolve("pre-hcd-20261004T000000Z"));
        Run two = assertExit(run(node), DsePreflight.EXIT_ERROR);
        assertThat(two.err).contains("several pre-hcd-<timestamp> snapshots in the data directories: " + TAG + ", pre-hcd-20261004T000000Z");
        Run chosen = assertExit(run(node, "--snapshot", TAG), DsePreflight.EXIT_READY);
        assertThat(chosen.report.schemas).containsExactly("data directories");
        for (String path : List.of("..", ".", "../" + TAG, ""))
            assertThat(assertExit(run(node, "--snapshot", path), DsePreflight.EXIT_ERROR).err)
                .as(path).contains("--snapshot takes the tag of a snapshot, not a path: " + path);
        assertThat(assertExit(run(node, "--snapshot", "pre-hcd-none"), DsePreflight.EXIT_ERROR).err)
            .contains("no snapshot pre-hcd-none of the system or system_schema tables");

        // options of the mode without it, and the reverse
        for (String option : DsePreflight.PAXOS_ROLLBACK_ONLY)
            assertThat(assertExit(run(node.args("--" + option, "x")), DsePreflight.EXIT_ERROR).err)
                .as(option).contains("--" + option + " applies only to --paxos-rollback");
        assertThat(assertExit(run(node, "--aggregate", node.root.toString()), DsePreflight.EXIT_ERROR).err).contains("--aggregate does not apply to --paxos-rollback");
        assertThat(assertExit(run(node, "--serial-consistency", "rf3"), DsePreflight.EXIT_ERROR).err)
            .contains("--serial-consistency needs <keyspace>=SERIAL or <keyspace>=LOCAL_SERIAL: rf3");
        assertThat(assertExit(run(node, "--serial-consistency", "rf3=QUORUM"), DsePreflight.EXIT_ERROR).err)
            .contains("--serial-consistency needs <keyspace>=SERIAL or <keyspace>=LOCAL_SERIAL: rf3=QUORUM");
        assertThat(assertExit(run(node, "--serial-consistency", "=SERIAL"), DsePreflight.EXIT_ERROR).err)
            .contains("--serial-consistency needs <keyspace>=SERIAL or <keyspace>=LOCAL_SERIAL: =SERIAL");
        assertThat(assertExit(run(node, "--serial-consistency", " =SERIAL"), DsePreflight.EXIT_ERROR).err)
            .contains("--serial-consistency needs <keyspace>=SERIAL or <keyspace>=LOCAL_SERIAL:  =SERIAL");
        assertThat(assertExit(run(node, "--commitlog-dir", node.root.toString()), DsePreflight.EXIT_ERROR).err)
            .contains("--commitlog-dir does not apply to --paxos-rollback");
        assertThat(assertExit(run(node, "--hints-dir", node.root.toString()), DsePreflight.EXIT_ERROR).err)
            .contains("--hints-dir does not apply to --paxos-rollback");
        assertThat(assertExit(run(node, "--serial-consistency", "rf3=SERIAL", "--serial-consistency", "rf3=LOCAL_SERIAL"), DsePreflight.EXIT_ERROR).err)
            .contains("--serial-consistency names keyspace rf3 more than once");
        assertThat(assertExit(run(node, "--paxos-dir", node.root.toString()), DsePreflight.EXIT_ERROR).err)
            .contains("Unrecognized option: --paxos-dir");
    }

    /** A Paxos rollback report is not a node report: the aggregate cannot use it. */
    @Test
    public void theAggregateModeDoesNotTakePaxosRollbackReports() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        Path reports = temporaryFolder.newFolder("reports").toPath();
        assertExit(run(node, reports.resolve("paxos.json")), DsePreflight.EXIT_READY);
        Run aggregate = run(new String[]{ "--aggregate", reports.toString() });
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(aggregate.out).contains("[UNREADABLE_REPORT] reports that cannot be read: paxos.json (not a node report of format 2)");
    }

    /**
     * A run after a complete restore of system is refused: no system sstable of the data directories then lies outside the
     * snapshot. An sstable HCD 2.0 wrote in any system table of any data directory lets it run.
     */
    @Test
    public void refusesARunAfterTheRestore() throws IOException
    {
        DseNodeFixture node = nodeWithEmptyPaxosSnapshot();
        restoreSystem(node.data);
        Map<String, String> before = node.fingerprint();
        Run restored = assertExit(run(node), DsePreflight.EXIT_ERROR);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(restored.err).contains("no system sstable of the data directories [" + node.data + "] lies outside the snapshot " + TAG);

        // HCD 2.0's Paxos sstable in a second data directory: accepted, and read
        Path second = node.root.resolve("data2");
        TableMetadata paxos = paxosMetadata(true);
        Path secondPaxos = Files.createDirectories(second.resolve(node.data.relativize(paxosDirectory(node))));
        writeSSTable(secondPaxos, paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, RF3, intKey(1))));
        String[] both = { "--data-dir", node.data.toString(), "--data-dir", second.toString() };
        Run accepted = assertExit(run(node, both), DsePreflight.EXIT_READY);
        assertThat(accepted.reads(RF3, intKey(1))).containsExactly("SERIAL READ");
        assertThat(accepted.partition(RF3, hex(intKey(1))).rowsListed.get(0).source).isEqualTo("data directory");

        // the second one restored too: refused
        Files.createDirectories(secondPaxos.resolve("snapshots").resolve(TAG));
        restoreSystem(second);
        assertThat(assertExit(run(node, both), DsePreflight.EXIT_ERROR).err)
            .contains("no system sstable of the data directories [" + node.data + ", " + second + "] lies outside the snapshot " + TAG);

        // an sstable written after the restore in the first one: accepted
        writeSSTable(paxosDirectory(node), paxos, BtiFormat.getInstance(), List.of(emptyProposal(paxos, RF3, intKey(1))));
        assertThat(assertExit(run(node), DsePreflight.EXIT_READY).reads(RF3, intKey(1))).containsExactly("SERIAL READ");
    }

    /**
     * Restores the system tables of a data directory from the snapshot {@link #TAG}, as a rollback does: the files of a
     * table are replaced by those of its snapshot, and removed when it has none.
     */
    private static void restoreSystem(Path dataDirectory) throws IOException
    {
        try (Stream<Path> tables = Files.list(dataDirectory.resolve("system")))
        {
            for (Path table : (Iterable<Path>) tables::iterator)
            {
                try (Stream<Path> files = Files.list(table))
                {
                    for (Path file : (Iterable<Path>) files::iterator)
                        if (Files.isRegularFile(file))
                            Files.delete(file);
                }
                Path snapshot = table.resolve("snapshots").resolve(TAG);
                if (!Files.isDirectory(snapshot))
                    continue;
                try (Stream<Path> files = Files.list(snapshot))
                {
                    for (Path file : (Iterable<Path>) files::iterator)
                        Files.copy(file, table.resolve(file.getFileName()));
                }
            }
        }
    }
}
