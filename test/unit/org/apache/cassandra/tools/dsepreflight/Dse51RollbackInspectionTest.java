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
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import com.google.common.primitives.Bytes;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.auth.CassandraAuthorizer;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.security.EncryptionContext;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.config.CassandraRelevantProperties.CLIENT_STORAGE_COMPATIBILITY_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.tools.dsepreflight.DseNodeFixture.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rollback check ({@code --rollback-check}, {@link Dse51RollbackInspection}), through the command line, on node 1
 * of the DSE 5.1.51 fixtures laid out as HCD 2.0 in {@code DSE_5_1} mode leaves it at its drain: DSE 5.1.51's files,
 * a {@code pre-hcd-*} snapshot of {@code system} and {@code system_schema}, a big {@code me} sstable written after it,
 * an empty commit log segment, a saved cache and the upgrade marker. Each refusal is made by one change to that node.
 */
public class Dse51RollbackInspectionTest
{
    private static final List<String> KEYSPACES_KEY = List.of("keyspace_name");
    private static final UUID NODE_2 = Dse51Fixtures.HOST_IDS.get(1);
    private static final UUID NODE_3 = Dse51Fixtures.HOST_IDS.get(2);
    private static final String SEGMENT = "CommitLog-7-1793990000000.log";
    private static final String TAG = Dse51PaxosRollbackTest.TAG;
    private static final long TIMESTAMP = 1793990000000L;
    /** The descriptor of DSE 5.1.51's hints file: its fields, its parameters {} and its checksums. */
    private static final int CAPTURED_DESCRIPTOR_SIZE = 4 + 8 + 16 + 4 + 4 + 2 + 4;
    private static final String LZ4 = "{\"compression\":{\"class_name\":\"LZ4Compressor\"}}";
    /** The address of node 3 in node 1's system.peers. */
    private static String node3Address;

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void initialise() throws IOException
    {
        // the sstables written here are big me, as a client in the DSE 5.1 mode writes them
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION)
                                                             .set(CLIENT_STORAGE_COMPATIBILITY_MODE, "DSE_5_1"))
        {
            DatabaseDescriptor.clientInitialization();
        }
        assertThat(BigFormat.getInstance().getLatestVersion().version)
        .isEqualTo(DseCompatibilityConfig.DSE_51_BIG_VERSION);
        Path systemTables = DseFixtures.dse51().systemSSTables(true);
        DseTableReader.TableRows peers = DseTableReader.readBig(List.of(new File(systemTables.getParent())),
                                                                systemTables.getFileName().toString(), "peers",
                                                                List.of("peer"), List.of());
        for (UntypedResultSet.Row row : peers.rows)
            if (row.has("host_id") && row.getUUID("host_id").equals(NODE_3))
                node3Address = row.getInetAddress("peer").getHostAddress();
        assertThat(node3Address).as("node 3 in node 1's system.peers").isNotNull();
    }

    // ---- runs ----

    private DsePreflightTest.Run run(Dse51NodeFixture node, String... extra) throws IOException
    {
        Path json = temporaryFolder.getRoot().toPath().resolve("rollback-" + UUID.randomUUID() + ".json");
        List<String> args = new ArrayList<>(List.of(node.rollbackCheckArgs()));
        args.addAll(List.of(extra));
        return DsePreflightTest.run(json, args.toArray(new String[0]));
    }

    /** The list {@code key} of the inputs of the report: {@code kept} or {@code to_remove}. */
    private static List<String> listed(DsePreflightTest.Run run, String key)
    {
        List<String> listed = new ArrayList<>();
        for (Object item : (List<?>) run.report.inputs.get(key))
            listed.add(String.valueOf(item));
        return listed;
    }

    private DsePreflightTest.Run assertReady(Dse51NodeFixture node, String... extra) throws IOException
    {
        DsePreflightTest.Run run = run(node, extra);
        assertThat(run.exitCode).as("%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_READY);
        assertThat(run.report.result).isEqualTo(NodeReport.READY);
        return run;
    }

    /** A run that blocks with {@code code} alone. */
    private DsePreflightTest.Run assertBlocked(Dse51NodeFixture node, String code, String... extra) throws IOException
    {
        DsePreflightTest.Run run = run(node, extra);
        assertThat(run.exitCode).as("%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(run.report.result).isEqualTo(NodeReport.BLOCKED);
        assertThat(run.codes(Finding.Severity.BLOCKING)).containsExactly(code);
        return run;
    }

    // ---- the node ----

    /** Node 1 laid out as HCD 2.0 in DSE_5_1 mode leaves it at its drain, ready for its rollback. */
    private Dse51NodeFixture node() throws IOException
    {
        Dse51NodeFixture node = Dse51NodeFixture.create(temporaryFolder.newFolder().toPath().toRealPath());
        for (String keyspace : List.of("system", "system_schema"))
            Dse51PaxosRollbackTest.snapshotKeyspace(node.data.resolve(keyspace), TAG);
        // an sstable HCD 2.0 wrote in DSE_5_1 mode, after the snapshot
        node.writeRows("system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                       row("hcd_ks").with("durable_writes", true)
                                    .with("replication", Map.of("class", "org.apache.cassandra.locator.SimpleStrategy",
                                                                "replication_factor", "3")));
        // the commit log a drain leaves: an empty segment of HCD 2.0's version
        deleteTree(node.commitLog);
        Files.createDirectories(node.commitLog);
        emptySegment(node.commitLog, CommitLogDescriptor.VERSION_40, 1793990000000L);
        Files.write(Files.createDirectories(savedCaches(node)).resolve("KeyCache-g.db"), new byte[]{ 1, 2, 3 });
        Files.write(node.metadata.resolve(DseUpgradeMarker.FILE_NAME), new byte[0]);
        return node;
    }

    private static Path savedCaches(Dse51NodeFixture node)
    {
        // the saved_caches_directory of the captured cassandra.yaml, under the node's directory
        return node.root.resolve("var").resolve("saved_caches");
    }

    private static Path hints(Dse51NodeFixture node) throws IOException
    {
        return node.hints.resolve(DseFixtures.dse51().hintsFile().getFileName());
    }

    /** A commit log segment holding its header only, then zeros: no sync section, no mutation. */
    /**
     * DSE 5.1.51's segment holding writes (to {@code system.peers} among others) moved to {@code directory} under the
     * name of a segment of this software, unpacked through {@code scratch}.
     */
    static Path segmentWithMutations(Path directory, Path scratch) throws IOException
    {
        Dse51Fixtures fixtures = DseFixtures.dse51();
        Path dse = fixtures.unpackCommitLogSegments(fixtures.killedCommitLogDirectory(), scratch).get(0);
        String name = dse.getFileName().toString().replace("CommitLog-6-", "CommitLog-7-");
        return Files.move(dse, directory.resolve(name));
    }

    private static void emptySegment(Path directory, int version, long id) throws IOException
    {
        CommitLogDescriptor descriptor = new CommitLogDescriptor(version, id, null, new EncryptionContext());
        ByteBuffer buffer = ByteBuffer.allocate(4096);
        CommitLogDescriptor.writeHeader(buffer, descriptor);
        Files.write(directory.resolve(descriptor.fileName()), buffer.array());
    }

    /** A hints file of the version given, its descriptor only, as {@code HintsDescriptor} lays it out. */
    private static void hintsFile(Path file, int version, UUID hostId) throws IOException
    {
        hintsFile(file, version, hostId, "{}", new byte[0]);
    }

    /** A hints file: the descriptor with these parameters (JSON), then {@code body}. */
    private static void hintsFile(Path file, int version, UUID hostId, String parameters, byte[] body)
    throws IOException
    {
        byte[] json = parameters.getBytes(StandardCharsets.UTF_8);
        CRC32 crc = new CRC32();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes))
        {
            out.writeInt(version);
            FBUtilities.updateChecksumInt(crc, version);
            long[] values = { TIMESTAMP, hostId.getMostSignificantBits(), hostId.getLeastSignificantBits() };
            for (long value : values)
            {
                out.writeLong(value);
                FBUtilities.updateChecksumInt(crc, (int) (value & 0xFFFFFFFFL));
                FBUtilities.updateChecksumInt(crc, (int) (value >>> 32));
            }
            out.writeInt(json.length);
            FBUtilities.updateChecksumInt(crc, json.length);
            out.writeInt((int) crc.getValue());
            out.write(json);
            crc.update(json, 0, json.length);
            out.writeInt((int) crc.getValue());
            out.write(body);
        }
        Files.write(file, bytes.toByteArray());
    }

    /** The bytes of DSE 5.1.51's hints file after its descriptor: its entries. */
    private static byte[] capturedEntries() throws IOException
    {
        byte[] file = Files.readAllBytes(DseFixtures.dse51().hintsFile());
        return Arrays.copyOfRange(file, CAPTURED_DESCRIPTOR_SIZE, file.length);
    }

    /** The entries of DSE 5.1.51's hints file in one LZ4 block, as a compressed hints file holds them. */
    private static byte[] capturedEntriesInOneLz4Block() throws IOException
    {
        return lz4Block(capturedEntries());
    }

    /** A block of a compressed hints file holding {@code data}, compressed with LZ4, an empty block if empty. */
    private static byte[] lz4Block(byte[] data) throws IOException
    {
        ICompressor lz4 = LZ4Compressor.create(Map.of());
        ByteBuffer compressed = ByteBuffer.allocate(lz4.initialCompressedBufferLength(data.length));
        lz4.compress(ByteBuffer.wrap(data), compressed);
        compressed.flip();
        return ByteBuffer.allocate(8 + compressed.remaining()).putInt(data.length).putInt(compressed.remaining())
                         .put(compressed).array();
    }

    private static Path tableDirectory(Dse51NodeFixture node, String keyspace, String table) throws IOException
    {
        return DseFixtures.dse51().tableDirectory(node.data.resolve(keyspace), table);
    }

    /** The Data.db file of the sstable {@code write} adds to {@code directory}, the only one it adds. */
    private static Path written(Path directory, IORunnable write) throws IOException
    {
        Set<Path> before;
        try (Stream<Path> files = Files.list(directory))
        {
            before = files.collect(Collectors.toSet());
        }
        write.run();
        try (Stream<Path> files = Files.list(directory))
        {
            List<Path> added = files.filter(f -> !before.contains(f) && f.toString().endsWith("-Data.db"))
                                    .collect(Collectors.toList());
            assertThat(added).hasSize(1);
            return added.get(0);
        }
    }

    /** Deletes the components of the sstable of a Data.db file. */
    private static void deleteSSTable(Path data) throws IOException
    {
        for (Path file : components(data))
            Files.delete(file);
    }

    /** The components of the sstable of a Data.db file. */
    private static List<Path> components(Path data) throws IOException
    {
        String prefix = data.getFileName().toString().replace("Data.db", "");
        try (Stream<Path> files = Files.list(data.getParent()))
        {
            return files.filter(f -> Files.isRegularFile(f) && f.getFileName().toString().startsWith(prefix))
                        .collect(Collectors.toList());
        }
    }

    /** {@code table} with the type {@code type} gives each of its columns. */
    private static TableMetadata rebuilt(TableMetadata table, Function<ColumnMetadata, AbstractType<?>> type)
    {
        TableMetadata.Builder builder = TableMetadata.builder(table.keyspace, table.name)
                                                     .partitioner(table.partitioner);
        for (ColumnMetadata column : table.partitionKeyColumns())
            builder.addPartitionKeyColumn(column.name, type.apply(column));
        for (ColumnMetadata column : table.clusteringColumns())
            builder.addClusteringColumn(column.name, type.apply(column));
        for (ColumnMetadata column : table.staticColumns())
            builder.addStaticColumn(column.name, type.apply(column));
        for (ColumnMetadata column : table.regularColumns())
            builder.addRegularColumn(column.name, type.apply(column));
        return builder.build();
    }

    static void deleteTree(Path root) throws IOException
    {
        try (Stream<Path> paths = Files.walk(root))
        {
            for (Path path : (Iterable<Path>) paths.sorted(Comparator.reverseOrder())::iterator)
                Files.delete(path);
        }
    }

    /** Runs {@code check} with {@code directory} at {@code permissions}; skipped where they do not apply. */
    private static void withPermissions(Path directory, String permissions, IORunnable check) throws IOException
    {
        Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString(permissions));
        try
        {
            Assume.assumeFalse("the permissions do not apply to this user", Files.isExecutable(directory));
            check.run();
        }
        finally
        {
            Files.setPosixFilePermissions(directory, PosixFilePermissions.fromString("rwx------"));
        }
    }

    private interface IORunnable
    {
        void run() throws IOException;
    }

    // ---- the tests ----

    /**
     * The node as HCD 2.0 in DSE_5_1 mode leaves it at its drain can go back: DSE 5.1.51's hints file is kept, as are
     * the marker and the snapshot; the commit log and the saved caches are removed; nothing of the node is written.
     */
    @Test
    public void aNodeWrittenByHcdInDse51ModeIsReady() throws IOException
    {
        Dse51NodeFixture node = node();
        Map<String, String> before = node.fingerprint();
        Set<String> scratchBefore = Dse51PreflightTest.scratchDirectories();
        DsePreflightTest.Run run = assertReady(node);
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(Dse51PreflightTest.scratchDirectories()).isEqualTo(scratchBefore);
        assertThat(run.report.kind).isEqualTo(NodeReport.ROLLBACK_CHECK);
        assertThat(run.report.source).isEqualTo(NodeReport.DSE_51);
        assertThat(run.codes(Finding.Severity.WARNING)).isEmpty();

        String target = NODE_3 + " (" + node3Address + ", release " + Dse51Fixtures.RELEASE_VERSION + ')';
        assertThat(run.messages("HINTS")).isEqualTo("hints files of version 1, kept: " + target + ": 1 file(s)");
        Path marker = node.metadata.resolve(DseUpgradeMarker.FILE_NAME);
        assertThat(run.messages("MIXED_PHASE_MARKER")).isEqualTo("the upgrade marker " + marker +
                                                                 ", kept by the rollback");
        assertThat(run.messages("SNAPSHOT")).isEqualTo("the restore of system and system_schema takes the snapshot " +
                                                       TAG);
        assertThat(listed(run, "kept"))
        .containsExactly("the snapshot " + TAG + " of system and system_schema", hints(node).toString(),
                         marker.toString());
        assertThat(listed(run, "to_remove"))
        .containsExactly(node.commitLog.resolve(SEGMENT).toString(),
                         savedCaches(node).resolve("KeyCache-g.db").toString());
        assertThat(run.messages("ROLLBACK_REMOVES")).contains(node.commitLog.resolve(SEGMENT).toString());
        assertThat(run.messages("ROLLBACK_KEEPS")).startsWith("kept by the rollback: the snapshot " + TAG);
        assertThat(run.out).startsWith("DSE 5.1 rollback check of this node")
                           .contains("Result: READY (0 blocking, 0 warnings, ");
    }

    /** An sstable DSE 5.1.51 cannot start on refuses the rollback, by kind. */
    @Test
    public void refusesTheSSTablesDse51CannotRead() throws IOException
    {
        Dse51NodeFixture node = node();
        Path table = tableDirectory(node, "system_schema", "keyspaces");
        Files.write(table.resolve("nb-900100-big-Data.db"), new byte[0]);
        Files.write(table.resolve("nb-900100-big-TOC.txt"), new byte[0]);
        assertThat(assertBlocked(node, "SSTABLE_FORMAT").messages("SSTABLE_FORMAT"))
        .isEqualTo(NodeInspector.NEWER_BIG + ": system_schema.keyspaces: 1 (nb-900100-big-Data.db)");
        Files.delete(table.resolve("nb-900100-big-Data.db"));
        Files.delete(table.resolve("nb-900100-big-TOC.txt"));

        String id = new UUIDBasedSSTableId(TimeUUID.Generator.nextTimeUUID()).toString();
        Files.write(table.resolve("me-" + id + "-big-Data.db"), new byte[0]);
        Files.write(table.resolve("me-" + id + "-big-TOC.txt"), new byte[0]);
        assertThat(assertBlocked(node, "SSTABLE_FORMAT").messages("SSTABLE_FORMAT"))
        .startsWith(NodeInspector.NON_NUMERIC_ID + ": system_schema.keyspaces: 1 (me-" + id);
        Files.delete(table.resolve("me-" + id + "-big-Data.db"));
        Files.delete(table.resolve("me-" + id + "-big-TOC.txt"));

        Files.write(table.resolve("bb-900101-bti-Data.db"), new byte[0]);
        Files.write(table.resolve("bb-900101-bti-TOC.txt"), new byte[0]);
        assertThat(assertBlocked(node, "SSTABLE_FORMAT").messages("SSTABLE_FORMAT"))
        .isEqualTo(NodeInspector.TRIE_FORMAT + ": system_schema.keyspaces: 1 (bb-900101-bti-Data.db)");
        Files.delete(table.resolve("bb-900101-bti-Data.db"));
        Files.delete(table.resolve("bb-900101-bti-TOC.txt"));

        Files.write(table.resolve("me-900102-big-Data.db"), new byte[0]);
        DsePreflightTest.Run withoutToc = assertBlocked(node, "SSTABLE_WITHOUT_TOC");
        assertThat(withoutToc.codes(Finding.Severity.BLOCKING)).containsExactly("SSTABLE_WITHOUT_TOC");
        assertThat(withoutToc.messages("SSTABLE_WITHOUT_TOC"))
        .isEqualTo(NodeInspector.WITHOUT_TOC + ": system_schema.keyspaces: 1 (me-900102-big-Data.db)");
    }

    /** A transaction log left in a table directory, also in place, and SAI files, which DSE 5.1.51 ignores. */
    @Test
    public void refusesATransactionLogAndWarnsAboutSaiFiles() throws IOException
    {
        Dse51NodeFixture node = node();
        Path tables = tableDirectory(node, "system_schema", "tables");
        Path sai = tables.resolve("me-1-big-SAI+ca+t_v+TermsData.db");
        Path saiAa = tables.resolve("me-1-big-SAI_t_v_Meta.db");
        Files.write(sai, new byte[0]);
        Files.write(saiAa, new byte[0]);
        DsePreflightTest.Run withSai = assertReady(node);
        assertThat(withSai.codes(Finding.Severity.WARNING)).containsExactly("SAI_FILES");
        assertThat(withSai.messages("SAI_FILES"))
        .isEqualTo("SAI component files, which DSE 5.1 ignores: " + sai + ", " + saiAa);

        Path log = DseFixtures.dse51().transactionLog(false);
        Path copy = tables.resolve(log.getFileName());
        Files.copy(log, copy);
        String message = "transaction logs of an operation HCD 2.0 did not finish, which DSE 5.1 would replay: " +
                         copy;
        assertThat(assertBlocked(node, "TRANSACTION_LOG").messages("TRANSACTION_LOG")).isEqualTo(message);
        // in place, the table's sstables are checked as the log leaves them, and only the log blocks
        assertThat(assertBlocked(node, "TRANSACTION_LOG", "--in-place").messages("TRANSACTION_LOG")).isEqualTo(message);
        // a log that fails verification (a record with a wrong checksum before the last) blocks as a log, not as
        // files that cannot be listed
        String record = new String(Files.readAllBytes(log), StandardCharsets.UTF_8).trim();
        String corrupt = record.substring(0, record.lastIndexOf('[')) + "[1]";
        Files.write(copy, (corrupt + '\n' + record + '\n').getBytes(StandardCharsets.UTF_8));
        DsePreflightTest.Run invalid = run(node, "--in-place");
        assertThat(invalid.codes(Finding.Severity.BLOCKING)).as("%s%s", invalid.out, invalid.err)
                                                            .containsExactlyInAnyOrder("TRANSACTION_LOG",
                                                                                       "TXN_LOG_INVALID");
        assertThat(invalid.messages("TRANSACTION_LOG")).isEqualTo(message);
    }

    /**
     * Commit log segments: DSE 5.1.51's own, kept for DSE 5.1 to replay even with mutations (those of a node killed
     * before its upgrade, left by a start refused before the replay); one that cannot be read; a directory missing or
     * not listed. Which entries of this software's segments count: {@link Dse51RollbackCommitLogTest}.
     */
    @Test
    public void checksTheCommitLog() throws IOException
    {
        Dse51NodeFixture node = node();
        Dse51Fixtures fixtures = DseFixtures.dse51();
        List<Path> segments = fixtures.unpackCommitLogSegments(fixtures.killedCommitLogDirectory(), node.commitLog);
        DsePreflightTest.Run withDseSegments = assertReady(node);
        assertThat(withDseSegments.findings("COMMITLOG_UNFLUSHED")).isEmpty();
        for (Path segment : segments)
            assertThat(listed(withDseSegments, "kept")).contains(segment.toString());
        assertThat(listed(withDseSegments, "to_remove")).contains(node.commitLog.resolve(SEGMENT).toString())
                                                       .doesNotContainAnyElementsOf(listed(withDseSegments, "kept"));
        for (Path segment : segments)
            Files.delete(segment);

        Path ours = segmentWithMutations(node.commitLog, temporaryFolder.newFolder().toPath());
        int entries = Dse51RollbackInspection.countEntries(new File(ours), new ArrayList<>());
        assertThat(entries).isPositive();
        assertThat(assertBlocked(node, "COMMITLOG_UNFLUSHED").messages("COMMITLOG_UNFLUSHED"))
        .isEqualTo("commit log segments holding mutations the restore does not replace (count), so the node was not " +
                   "drained after they were written: " + ours.getFileName() + " (" + entries + ')');
        assertThat(assertBlocked(node, "COMMITLOG_UNFLUSHED", "--in-place").messages("COMMITLOG_UNFLUSHED"))
        .isEqualTo("commit log segments holding mutations the rollback would lose (count), so the node was not " +
                   "drained after they were written: " + ours.getFileName() + " (" + entries + ')');
        Files.delete(ours);

        Files.write(node.commitLog.resolve("CommitLog-7-1793990000001.log"), new byte[]{ 0, 0, 0, 7 });
        assertThat(assertBlocked(node, "COMMITLOG_UNREADABLE").messages("COMMITLOG_UNREADABLE"))
        .startsWith("commit log segments that cannot be read to their end: CommitLog-7-1793990000001.log (");
        Files.delete(node.commitLog.resolve("CommitLog-7-1793990000001.log"));

        withPermissions(node.commitLog, "---------", () -> {
            assertThat(assertBlocked(node, "COMMITLOG_UNREADABLE").messages("COMMITLOG_UNREADABLE"))
            .isEqualTo("cannot list the commit log directory " + node.commitLog);
        });

        deleteTree(node.commitLog);
        DsePreflightTest.Run missing = assertBlocked(node, "COMMITLOG_DIRECTORY_MISSING");
        assertThat(missing.messages("COMMITLOG_DIRECTORY_MISSING"))
        .isEqualTo("no commit log directory at " + node.commitLog);
    }

    /**
     * A hints file of another version than 1, by its name or by its descriptor, or whose descriptor is empty or
     * damaged, refuses the rollback; a file is taken by the host its descriptor names.
     */
    @Test
    public void refusesHintsFilesOfAnotherVersionOrADamagedDescriptor() throws IOException
    {
        Dse51NodeFixture node = node();
        Path byName = node.hints.resolve(NODE_2 + "-1793990000000-2.hints");
        hintsFile(byName, 2, NODE_2);
        assertThat(assertBlocked(node, "HINTS_VERSION").messages("HINTS_VERSION"))
        .isEqualTo("hints files of a version DSE 5.1 never delivers: " + byName.getFileName() +
                   " (version 2 by its name)");
        Files.delete(byName);
        Path dse6 = node.hints.resolve(NODE_2 + "-1793990000000-v1.hints");
        hintsFile(dse6, 1, NODE_2);
        assertThat(assertBlocked(node, "HINTS_VERSION").messages("HINTS_VERSION"))
        .contains(dse6.getFileName() + " (version v1 by its name)");
        Files.delete(dse6);

        Path byDescriptor = node.hints.resolve(NODE_2 + "-1793990000000-1.hints");
        hintsFile(byDescriptor, 2, NODE_2);
        assertThat(assertBlocked(node, "HINTS_VERSION").messages("HINTS_VERSION"))
        .contains(byDescriptor.getFileName() + " (version 2 by its descriptor)");

        Files.write(byDescriptor, new byte[0]);
        assertThat(assertBlocked(node, "HINTS_DESCRIPTOR_UNREADABLE").messages("HINTS_DESCRIPTOR_UNREADABLE"))
        .isEqualTo("hints files whose descriptor is empty or cannot be read: " + byDescriptor.getFileName() +
                   " (empty)");
        hintsFile(byDescriptor, 1, NODE_2);
        byte[] damaged = Files.readAllBytes(byDescriptor);
        damaged[30] ^= 1;
        Files.write(byDescriptor, damaged);
        assertThat(assertBlocked(node, "HINTS_DESCRIPTOR_UNREADABLE").messages("HINTS_DESCRIPTOR_UNREADABLE"))
        .startsWith("hints files whose descriptor is empty or cannot be read: " + byDescriptor.getFileName() + " (");

        // named for node 2, its descriptor naming node 3: DSE 5.1.51 opens a file by its descriptor's name
        hintsFile(byDescriptor, 1, NODE_3);
        assertThat(assertBlocked(node, "HINTS_DAMAGED").messages("HINTS_DAMAGED"))
        .isEqualTo("hints files of version 1 DSE 5.1 would set aside as corrupt or never deliver: " +
                   byDescriptor.getFileName() + " (its descriptor names it " + NODE_3 + "-" + TIMESTAMP + "-1.hints)");
        Files.delete(byDescriptor);
        hintsFile(node.hints.resolve(NODE_3 + "-" + TIMESTAMP + "-1.hints"), 1, NODE_3);
        assertThat(assertReady(node).messages("HINTS"))
        .isEqualTo("hints files of version 1, kept: " + NODE_3 + " (" + node3Address + ", release " +
                   Dse51Fixtures.RELEASE_VERSION + "): 2 file(s)");
    }

    /**
     * A version-1 file DSE 5.1.51 would set aside as corrupt (its disk failure policy then stops the node) or never
     * deliver blocks, and is not kept: an entry size whose checksum does not match, zeros after its last entry, a
     * negative size, a compression DSE 5.1.51 cannot build or that is not a class with options (null among them), an
     * encryption.
     */
    @Test
    public void refusesHintsFilesDse51WouldSetAsideOrNeverDeliver() throws IOException
    {
        Dse51NodeFixture node = node();
        Path captured = hints(node);
        byte[] original = Files.readAllBytes(captured);
        String name = captured.getFileName().toString();
        String prefix = "hints files of version 1 DSE 5.1 would set aside as corrupt or never deliver: ";

        byte[] sizeChecksum = original.clone();
        sizeChecksum[CAPTURED_DESCRIPTOR_SIZE + 4] ^= 1;
        Files.write(captured, sizeChecksum);
        DsePreflightTest.Run run = assertBlocked(node, "HINTS_DAMAGED");
        assertThat(run.messages("HINTS_DAMAGED"))
        .isEqualTo(prefix + name + " (an entry size whose checksum does not match, at byte 0 of its entries)");
        assertThat(listed(run, "kept")).doesNotContain(captured.toString());
        assertThat(run.messages("HINTS")).isEmpty();

        Files.write(captured, Arrays.copyOf(original, original.length + 16));
        assertThat(assertBlocked(node, "HINTS_DAMAGED").messages("HINTS_DAMAGED"))
        .isEqualTo(prefix + name + " (zeros after its last entry, at byte " +
                   (original.length - CAPTURED_DESCRIPTOR_SIZE) + " of its entries)");
        Files.delete(captured);

        Path file = node.hints.resolve(NODE_3 + "-" + TIMESTAMP + "-1.hints");
        String other = file.getFileName().toString();
        ByteArrayOutputStream negative = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(negative))
        {
            CRC32 crc = new CRC32();
            out.writeInt(-5);
            FBUtilities.updateChecksumInt(crc, -5);
            out.writeInt((int) crc.getValue());
        }
        hintsFile(file, 1, NODE_3, "{}", negative.toByteArray());
        assertThat(assertBlocked(node, "HINTS_DAMAGED").messages("HINTS_DAMAGED"))
        .isEqualTo(prefix + other + " (a negative entry size, at byte 0 of its entries)");

        Map<String, String> damaged = new LinkedHashMap<>();
        damaged.put("{\"compression\":{\"class_name\":\"LZ4Compressor\"," +
                    "\"parameters\":{\"chunk_length_in_kb\":\"64\"}}}",
                    "its compression {class_name=LZ4Compressor, parameters={chunk_length_in_kb=64}} is not one DSE " +
                    "5.1 builds: the option chunk_length_in_kb is not one LZ4Compressor supports in DSE 5.1");
        damaged.put("{\"compression\":{\"class_name\":\"ZstdCompressor\"}}",
                    "its compression {class_name=ZstdCompressor} is not one DSE 5.1 builds: the class " +
                    "ZstdCompressor is not one DSE 5.1 builds");
        damaged.put("{\"compression\":{\"class_name\":\"\"}}",
                    "its compression {class_name=} is not one DSE 5.1 builds: it names no class");
        damaged.put("{\"compression\":\"LZ4Compressor\"}", "its compression LZ4Compressor is not a class with options");
        damaged.put("{\"compression\":null}", "its compression null is not a class with options");
        damaged.put("{\"compression\":{\"class_name\":\"LZ4Compressor\",\"parameters\":\"fast\"}}",
                    "the options fast of its compression are not a map");
        for (Map.Entry<String, String> parameters : damaged.entrySet())
        {
            hintsFile(file, 1, NODE_3, parameters.getKey(), new byte[0]);
            assertThat(assertBlocked(node, "HINTS_DAMAGED").messages("HINTS_DAMAGED"))
            .isEqualTo(prefix + other + " (" + parameters.getValue() + ')');
        }
        hintsFile(file, 1, NODE_3, "{not json", new byte[0]);
        assertThat(assertBlocked(node, "HINTS_DESCRIPTOR_UNREADABLE").messages("HINTS_DESCRIPTOR_UNREADABLE"))
        .contains(other + " (");
    }

    /** A version-1 file of which DSE 5.1.51 drops some hints is kept, with a warning: cut short, a hint mismatched. */
    @Test
    public void warnsAboutHintsFilesDse51DeliversInPart() throws IOException
    {
        Dse51NodeFixture node = node();
        Path captured = hints(node);
        byte[] original = Files.readAllBytes(captured);
        String name = captured.getFileName().toString();
        List<byte[]> hints = DseFixtures.hintsRecords(captured);
        int lastEntry = 0;
        for (byte[] hint : hints.subList(0, hints.size() - 1))
            lastEntry += 8 + hint.length + 4;

        Files.write(captured, Arrays.copyOf(original, CAPTURED_DESCRIPTOR_SIZE + lastEntry + 10));
        DsePreflightTest.Run cut = assertReady(node);
        assertThat(cut.codes(Finding.Severity.WARNING)).containsExactly("HINTS_TRUNCATED");
        assertThat(cut.messages("HINTS_TRUNCATED"))
        .isEqualTo("hints files of version 1 of which DSE 5.1 drops some hints: " + name + " (a partial entry " +
                   "at byte " + lastEntry + " of its entries)");
        assertThat(listed(cut, "kept")).contains(captured.toString());

        byte[] hintChecksum = original.clone();
        hintChecksum[CAPTURED_DESCRIPTOR_SIZE + 8 + hints.get(0).length - 1] ^= 1; // the last byte of the first hint
        Files.write(captured, hintChecksum);
        assertThat(assertReady(node).messages("HINTS_TRUNCATED"))
        .endsWith(name + " (1 hint(s) whose checksum does not match)");
    }

    /**
     * A compressed version-1 file is read through its decompressor, crc_check_chance and an option without a value
     * as DSE 5.1.51 reads them, an empty block between two entries as no data; an empty block inside an entry, a block
     * cut short, zeros after the last block or a block that does not decompress block the rollback.
     */
    @Test
    public void readsACompressedHintsFileThroughItsDecompressor() throws IOException
    {
        Dse51NodeFixture node = node();
        Files.delete(hints(node));
        byte[] block = capturedEntriesInOneLz4Block();
        Path file = node.hints.resolve(NODE_3 + "-" + TIMESTAMP + "-1.hints");
        String name = file.getFileName().toString();
        String prefix = "hints files of version 1 DSE 5.1 would set aside as corrupt or never deliver: " + name;
        int firstBlock = 40 + LZ4.length();
        for (String parameters : List.of(LZ4, "{\"compression\":{\"class_name\":\"LZ4Compressor\"," +
                                              "\"parameters\":{\"crc_check_chance\":\"0.5\"," +
                                              "\"lz4_compressor_type\":null}}}"))
        {
            hintsFile(file, 1, NODE_3, parameters, block);
            DsePreflightTest.Run run = assertReady(node);
            assertThat(run.codes(Finding.Severity.WARNING)).isEmpty();
            assertThat(listed(run, "kept")).contains(file.toString());
        }

        byte[] empty = lz4Block(new byte[0]);
        // DSE 5.1.51's reader ends a page at an empty block between two entries and reads on from the next block
        hintsFile(file, 1, NODE_3, LZ4, Bytes.concat(empty, block));
        DsePreflightTest.Run afterAnEmptyBlock = assertReady(node);
        assertThat(afterAnEmptyBlock.codes(Finding.Severity.WARNING)).isEmpty();
        assertThat(listed(afterAnEmptyBlock, "kept")).contains(file.toString());
        // inside an entry, it reads the rest of the entry as the size of the next one
        byte[] entries = capturedEntries();
        byte[] head = lz4Block(Arrays.copyOf(entries, 4));
        hintsFile(file, 1, NODE_3, LZ4,
                  Bytes.concat(head, empty, lz4Block(Arrays.copyOfRange(entries, 4, entries.length))));
        assertThat(assertBlocked(node, "HINTS_DAMAGED").messages("HINTS_DAMAGED"))
        .isEqualTo(prefix + " (an empty compressed block inside a hint, at byte " + (firstBlock + head.length) +
                   " of the file)");

        hintsFile(file, 1, NODE_3, LZ4, Arrays.copyOf(block, block.length + 8));
        assertThat(assertBlocked(node, "HINTS_DAMAGED").messages("HINTS_DAMAGED"))
        .isEqualTo(prefix + " (zeros after its last compressed block, at byte " + (firstBlock + block.length) +
                   " of the file)");
        hintsFile(file, 1, NODE_3, LZ4, Arrays.copyOf(block, block.length - 1));
        assertThat(assertBlocked(node, "HINTS_DAMAGED").messages("HINTS_DAMAGED"))
        .isEqualTo(prefix + " (a compressed block cut short, at byte " + firstBlock + " of the file)");
        ByteBuffer garbage = ByteBuffer.allocate(8 + 16).putInt(1000).putInt(16);
        while (garbage.hasRemaining())
            garbage.put((byte) 0xFF);
        hintsFile(file, 1, NODE_3, LZ4, garbage.array());
        assertThat(assertBlocked(node, "HINTS_DAMAGED").messages("HINTS_DAMAGED"))
        .startsWith(prefix + " (a compressed block that cannot be decompressed, at byte " + firstBlock + " of the " +
                    "file: ");
    }

    /** A version-1 file the check cannot read here blocks without being called damaged. */
    @Test
    public void refusesAHintsFileItCannotReadHere() throws IOException
    {
        Dse51NodeFixture node = node();
        Files.delete(hints(node));
        Path file = node.hints.resolve(NODE_3 + "-" + TIMESTAMP + "-1.hints");
        String prefix = "hints files of version 1 this check cannot read to their end: " + file.getFileName() + " (";
        for (String encrypting : List.of("EncryptingLZ4Compressor", "Encryptor",
                                         "org.apache.cassandra.io.compress.EncryptingSnappyCompressor"))
        {
            hintsFile(file, 1, NODE_3, "{\"compression\":{\"class_name\":\"" + encrypting + "\"}}", new byte[0]);
            DsePreflightTest.Run run = assertBlocked(node, "HINTS_UNVERIFIED");
            assertThat(run.messages("HINTS_UNVERIFIED"))
            .isEqualTo(prefix + "its compressor " + encrypting + " encrypts, and this software does not have it)");
            assertThat(listed(run, "kept")).doesNotContain(file.toString());
        }
        hintsFile(file, 1, NODE_3, "{\"encryption\":{\"cipher\":\"AES/CBC/PKCS5Padding\"}}", new byte[0]);
        assertThat(assertBlocked(node, "HINTS_UNVERIFIED").messages("HINTS_UNVERIFIED"))
        .isEqualTo(prefix + "its descriptor has an encryption parameter, which this check does not read)");
        // a block larger than any array, whatever the heap of the check
        ByteBuffer large = ByteBuffer.allocate(8 + 16).putInt(Integer.MAX_VALUE).putInt(16);
        hintsFile(file, 1, NODE_3, LZ4, large.array());
        assertThat(assertBlocked(node, "HINTS_UNVERIFIED").messages("HINTS_UNVERIFIED"))
        .isEqualTo(prefix + "a compressed block of 16 bytes, " + Integer.MAX_VALUE + " uncompressed, at byte " +
                   (40 + LZ4.length()) + " of the file, above what this JVM holds)");
    }

    /** The companions of a hints file of version 1 are kept with it; a hints directory missing or not listed. */
    @Test
    public void checksTheHintsDirectory() throws IOException
    {
        Dse51NodeFixture node = node();
        Path hints = hints(node);
        String base = hints.getFileName().toString().replace(".hints", "");
        Path crc = Files.write(node.hints.resolve(base + ".crc32"), "0".getBytes(StandardCharsets.UTF_8));
        Path statistics = Files.write(node.hints.resolve(base + "-Statistics.hints"), new byte[8]);
        assertThat(listed(assertReady(node), "kept"))
        .containsSubsequence(hints.toString(), crc.toString(), statistics.toString());

        withPermissions(node.hints, "---------", () -> {
            assertThat(assertBlocked(node, "HINTS_UNREADABLE").messages("HINTS_UNREADABLE"))
            .isEqualTo("cannot list the hints directory " + node.hints);
        });

        deleteTree(node.hints);
        DsePreflightTest.Run missing = assertBlocked(node, "HINTS_DIRECTORY_MISSING");
        assertThat(missing.messages("HINTS_DIRECTORY_MISSING")).isEqualTo("no hints directory at " + node.hints);
    }

    /** The hints DSE 5.1.51 does not deliver: for a node of HCD 2.0, or no release, for a host left; targets unread. */
    @Test
    public void warnsAboutHintsDse51DoesNotDeliver() throws IOException
    {
        Dse51NodeFixture node = node();
        String release = FBUtilities.getReleaseVersionString();
        node.writeRows("system", "peers", List.of("peer"), List.of(),
                       row(InetAddress.getByName(node3Address)).with("release_version", release));
        DsePreflightTest.Run forHcd = assertReady(node);
        assertThat(forHcd.codes(Finding.Severity.WARNING)).containsExactly("HINTS_FOR_HCD");
        assertThat(forHcd.messages("HINTS_FOR_HCD"))
        .startsWith("hints files for targets system.peers does not show running DSE 5.1, which DSE 5.1 does not " +
                    "deliver to: " + NODE_3 + " (" + node3Address + ", release ");

        node.writeRows("system", "peers", List.of("peer"), List.of(),
                       row(InetAddress.getByName(node3Address)).with("release_version", null));
        DsePreflightTest.Run noRelease = assertReady(node);
        assertThat(noRelease.messages("HINTS_FOR_HCD"))
        .endsWith(NODE_3 + " (" + node3Address + ", release not recorded): 1 file(s)");

        node.deleteRows("system", "peers", List.of("peer"), List.of(), row(InetAddress.getByName(node3Address)));
        DsePreflightTest.Run unknown = assertReady(node);
        assertThat(unknown.codes(Finding.Severity.WARNING)).containsExactly("HINTS_FOR_UNKNOWN_TARGET");
        assertThat(unknown.messages("HINTS_FOR_UNKNOWN_TARGET"))
        .isEqualTo("hints files for host ids in neither system.local nor system.peers, which DSE 5.1 never " +
                   "delivers nor removes: " + NODE_3 + " (unknown): 1 file(s)");

        try (Stream<Path> files = Files.list(tableDirectory(node, "system", "peers")))
        {
            for (Path file : (Iterable<Path>) files::iterator)
                if (file.getFileName().toString().endsWith("-Statistics.db"))
                    Files.write(file, new byte[]{ 1, 2, 3 });
        }
        DsePreflightTest.Run notChecked = assertReady(node);
        assertThat(notChecked.codes(Finding.Severity.WARNING)).containsExactly("HINTS_TARGETS_UNKNOWN");
        assertThat(notChecked.messages("HINTS_TARGETS_UNKNOWN"))
        .startsWith("cannot read system.local and system.peers of the data directories: ");
        assertThat(notChecked.messages("HINTS")).endsWith(NODE_3 + " (not checked): 1 file(s)");
    }

    /**
     * A batch left in system.batches refuses the rollback: the drain does not replay it, and the restore replaces it
     * (in place, a batch left is one the replay before the drain did not take, which the check does not hand to DSE
     * 5.1.51). Batches replayed and removed do not.
     */
    @Test
    public void refusesABatchLeftInSystemBatches() throws IOException
    {
        Dse51NodeFixture node = node();
        Path batches = DseFixtures.dse51().batchesSSTableDirectory();
        Dse51NodeFixture.copyTree(batches, node.data.resolve("system").resolve(batches.getFileName().toString()));
        List<UntypedResultSet.Row> left = DseTableReader.readBig(List.of(new File(node.data)), "system", "batches",
                                                                 List.of("id"), List.of()).rows;
        assertThat(assertBlocked(node, "PENDING_BATCHES").messages("PENDING_BATCHES"))
        .isEqualTo("batches in system.batches, which the drain does not replay and the restore replaces: 2");
        assertThat(assertBlocked(node, "PENDING_BATCHES", "--in-place").messages("PENDING_BATCHES"))
        .isEqualTo("batches in system.batches, which the drain does not replay: 2");

        // the deletions of the replayed batches, flushed by the drain
        node.deleteRows("system", "batches", List.of("id"), List.of(),
                        left.stream().map(r -> row(r.getTimeUUID("id"))).toArray(DseNodeFixture.SchemaRow[]::new));
        assertThat(assertReady(node).report.findings).noneMatch(f -> f.code.equals("PENDING_BATCHES"));
    }

    /** A system.batches that cannot be read refuses the rollback: its batches cannot be counted. */
    @Test
    public void refusesASystemBatchesItCannotRead() throws IOException
    {
        Dse51NodeFixture node = node();
        Path batches = DseFixtures.dse51().batchesSSTableDirectory();
        Path copy = node.data.resolve("system").resolve(batches.getFileName().toString());
        Dse51NodeFixture.copyTree(batches, copy);
        Path data = copy.resolve("me-1-big-Data.db");
        Files.write(data, Arrays.copyOf(Files.readAllBytes(data), 7));
        DsePreflightTest.Run run = assertBlocked(node, "BATCHES_UNREADABLE");
        assertThat(run.messages("BATCHES_UNREADABLE")).startsWith("cannot read system.batches of the data " +
                                                                  "directories: ");
        assertThat(run.findings("PENDING_BATCHES")).isEmpty();
    }

    /**
     * Without a complete snapshot of system and system_schema there is nothing to restore; with several pre-hcd-*
     * ones, complete or not, as for --paxos-rollback, the one the restore takes is named with --snapshot, any tag.
     */
    @Test
    public void checksTheSnapshotOfTheSystemTables() throws IOException
    {
        Dse51NodeFixture node = node();
        // a snapshot of another table of system is a candidate too, as for the Paxos rollback mode
        String paxosOnly = "pre-hcd-20261109T100000Z";
        Path paxosSnapshot = Files.createDirectories(node.data.resolve("system")
                                                              .resolve(DseFixtures.dse51().paxosSSTableDirectory()
                                                                                  .getFileName().toString())
                                                              .resolve("snapshots").resolve(paxosOnly));
        assertThat(assertBlocked(node, "SNAPSHOT_AMBIGUOUS").messages("SNAPSHOT_AMBIGUOUS"))
        .isEqualTo("several pre-hcd-* snapshots: " + TAG + ", " + paxosOnly);
        Files.delete(paxosSnapshot);
        String later = "pre-hcd-20261108T100000Z";
        for (String keyspace : List.of("system", "system_schema"))
            Dse51PaxosRollbackTest.snapshotKeyspace(node.data.resolve(keyspace), later);
        assertThat(assertBlocked(node, "SNAPSHOT_AMBIGUOUS").messages("SNAPSHOT_AMBIGUOUS"))
        .isEqualTo("several pre-hcd-* snapshots: " + TAG + ", " + later);
        assertThat(assertReady(node, "--snapshot", later).messages("SNAPSHOT"))
        .isEqualTo("the restore of system and system_schema takes the snapshot " + later);
        assertThat(assertBlocked(node, "SNAPSHOT_MISSING", "--snapshot", "pre-hcd-other").messages("SNAPSHOT_MISSING"))
        .startsWith("the snapshot pre-hcd-other lacks system.local, system.peers, system_schema.keyspaces")
        .endsWith(", system_schema.indexes");
        DsePreflightTest.Run path = run(node, "--snapshot", "a/b");
        assertThat(path.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(path.err).isEqualTo("--snapshot takes the tag of a snapshot, not a path: a/b\n");

        for (String keyspace : List.of("system", "system_schema"))
            Dse51PaxosRollbackTest.snapshotKeyspace(node.data.resolve(keyspace), "before-upgrade");
        assertThat(assertReady(node, "--snapshot", "before-upgrade").messages("SNAPSHOT"))
        .endsWith(" the snapshot before-upgrade");
        // a copy of system.local without its sstables is no snapshot of it
        deleteTree(tableDirectory(node, "system", "local").resolve("snapshots").resolve("before-upgrade"));
        Files.createDirectories(tableDirectory(node, "system", "local").resolve("snapshots").resolve("before-upgrade"));
        assertThat(assertBlocked(node, "SNAPSHOT_MISSING", "--snapshot", "before-upgrade").messages("SNAPSHOT_MISSING"))
        .isEqualTo("the snapshot before-upgrade lacks system.local");
        // nor is a copy of system_schema.keyspaces without its sstables
        Path keyspaces = tableDirectory(node, "system_schema", "keyspaces").resolve("snapshots").resolve(later);
        deleteTree(keyspaces);
        Files.createDirectories(keyspaces);
        assertThat(assertBlocked(node, "SNAPSHOT_MISSING", "--snapshot", later).messages("SNAPSHOT_MISSING"))
        .isEqualTo("the snapshot " + later + " lacks system_schema.keyspaces");
        // an incomplete pre-hcd-* snapshot still makes the default ambiguous
        assertThat(assertBlocked(node, "SNAPSHOT_AMBIGUOUS").messages("SNAPSHOT_AMBIGUOUS"))
        .isEqualTo("several pre-hcd-* snapshots: " + TAG + ", " + later);

        for (String keyspace : List.of("system", "system_schema"))
            try (Stream<Path> tables = Files.list(node.data.resolve(keyspace)))
            {
                for (Path table : (Iterable<Path>) tables::iterator)
                    if (Files.exists(table.resolve("snapshots")))
                        deleteTree(table.resolve("snapshots"));
            }
        assertThat(assertBlocked(node, "SNAPSHOT_MISSING").messages("SNAPSHOT_MISSING"))
        .isEqualTo("no pre-hcd-* snapshot under system or system_schema");
    }

    /** With two data directories, a table held with sstables in one and as an empty copy in the other is held. */
    @Test
    public void readsTheSnapshotOfSeveralDataDirectories() throws IOException
    {
        Dse51NodeFixture node = node();
        Path second = node.root.resolve("var").resolve("data2");
        Path local = tableDirectory(node, "system", "local");
        Files.createDirectories(second.resolve("system").resolve(local.getFileName()).resolve("snapshots")
                                      .resolve(TAG));
        String[] dataDirectories = { "--data-dir", node.data.toString(), "--data-dir", second.toString() };
        assertThat(assertReady(node, dataDirectories).messages("SNAPSHOT")).endsWith(" the snapshot " + TAG);
        deleteTree(tableDirectory(node, "system_schema", "views").resolve("snapshots"));
        assertThat(assertBlocked(node, "SNAPSHOT_MISSING", dataDirectories).messages("SNAPSHOT_MISSING"))
        .isEqualTo("the snapshot " + TAG + " lacks system_schema.views");
    }

    /**
     * The marker HCD 2.0 writes at its first start in the mode: without it, or without the metadata directory, the
     * directory read may not be HCD 2.0's; one that can be listed but not searched is read by the names listed. The
     * file that owes the fill of the reverse index is kept with it.
     */
    @Test
    public void checksTheMarker() throws IOException
    {
        Dse51NodeFixture node = node();
        Path marker = node.metadata.resolve(DseUpgradeMarker.FILE_NAME);
        withPermissions(node.metadata, "r--------", () -> {
            assertThat(listed(assertReady(node), "kept")).contains(marker.toString());
        });
        withPermissions(node.metadata, "---------", () -> {
            assertThat(assertBlocked(node, "METADATA_UNREADABLE").messages("METADATA_UNREADABLE"))
            .isEqualTo("cannot list the metadata directory " + node.metadata);
        });
        Path fillOwed = node.metadata.resolve(CassandraAuthorizer.RESOURCE_INDEX_FILL_OWED);
        Files.write(fillOwed, new byte[0]);
        assertThat(listed(assertReady(node), "kept")).endsWith(marker.toString(), fillOwed.toString());
        Files.delete(fillOwed);
        Files.delete(marker);
        assertThat(assertBlocked(node, "MARKER_NOT_FOUND").messages("MARKER_NOT_FOUND"))
        .isEqualTo("no " + DseUpgradeMarker.FILE_NAME + " in the metadata directory " + node.metadata);
        deleteTree(node.metadata);
        assertThat(assertBlocked(node, "MARKER_NOT_FOUND").messages("MARKER_NOT_FOUND"))
        .isEqualTo("the metadata directory " + node.metadata + " does not exist");
    }

    /**
     * The inputs: a data directory that does not exist, a table directory that cannot be listed, DSE's cassandra.yaml
     * that cannot be read, the default of the saved caches directory.
     */
    @Test
    public void checksTheInputs() throws IOException
    {
        Dse51NodeFixture node = node();
        Path missing = node.root.resolve("no-such-data");
        assertThat(assertBlocked(node, "UNREADABLE_INPUT", "--data-dir", missing.toString(), "--data-dir",
                                 node.data.toString()).messages("UNREADABLE_INPUT"))
        .isEqualTo("the data directory " + missing + " does not exist or is not a directory");

        Path table = tableDirectory(node, "system_auth", "role_permissions");
        withPermissions(table, "---------", () -> {
            assertThat(assertBlocked(node, "UNREADABLE_INPUT").messages("UNREADABLE_INPUT"))
            .startsWith("cannot list the table directory " + table + ": ");
        });

        node.replace(NodeLayout.CASSANDRA_YAML, "saved_caches_directory: ", "# saved_caches_directory: ");
        DsePreflightTest.Run defaults = assertReady(node);
        assertThat(defaults.messages("DEFAULTS_ASSUMED"))
        .isEqualTo("DSE's cassandra.yaml does not set these directories, DSE's defaults are assumed: " +
                   "saved_caches_directory: " + NodeLayout.DSE_STORAGE_DIR.resolve("saved_caches"));
        assertThat(defaults.report.inputs)
        .containsEntry("saved_caches_directory", NodeLayout.DSE_STORAGE_DIR.resolve("saved_caches").toString());
        // an empty one is unset
        node.replace(NodeLayout.CASSANDRA_YAML, "# saved_caches_directory: ", "saved_caches_directory: \"\"\n# ");
        assertThat(assertReady(node).messages("DEFAULTS_ASSUMED")).isEqualTo(defaults.messages("DEFAULTS_ASSUMED"));
        // one set but missing removes nothing, without a warning: it may never have been created
        Path missingCaches = node.root.resolve("no-caches");
        node.replace(NodeLayout.CASSANDRA_YAML, "saved_caches_directory: \"\"", "saved_caches_directory: " +
                                                                                  missingCaches);
        DsePreflightTest.Run noCaches = assertReady(node);
        assertThat(noCaches.codes(Finding.Severity.WARNING)).isEmpty();
        assertThat(noCaches.report.inputs).containsEntry("saved_caches_directory", missingCaches.toString());
        assertThat(listed(noCaches, "to_remove")).containsExactly(node.commitLog.resolve(SEGMENT).toString());

        Files.write(node.conf.resolve(NodeLayout.CASSANDRA_YAML), "[not, a, map".getBytes(StandardCharsets.UTF_8));
        DsePreflightTest.Run yaml = run(node, "--data-dir", node.data.toString(), "--commitlog-dir",
                                        node.commitLog.toString(), "--hints-dir", node.hints.toString());
        assertThat(yaml.exitCode).as("%s%s", yaml.out, yaml.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(yaml.codes(Finding.Severity.BLOCKING)).containsExactly("UNREADABLE_INPUT");
        assertThat(yaml.messages("UNREADABLE_INPUT")).startsWith("cannot read cassandra.yaml");
    }

    /**
     * The saved caches directory of --saved-caches-dir, where HCD 2.0's cassandra.yaml sets another one: its files
     * listed for removal; a directory given that is missing or cannot be listed is said; the option is the check's.
     */
    @Test
    public void takesTheSavedCachesDirectoryOfTheOption() throws IOException
    {
        Dse51NodeFixture node = node();
        Path hcdCaches = Files.createDirectories(node.root.resolve("hcd-saved-caches"));
        Path cache = Files.write(hcdCaches.resolve("RowCache-h.db"), new byte[]{ 4, 5, 6 });
        DsePreflightTest.Run run = assertReady(node, "--saved-caches-dir", hcdCaches.toString());
        assertThat(run.report.inputs).containsEntry("saved_caches_directory", hcdCaches.toString());
        assertThat(listed(run, "to_remove"))
        .contains(cache.toString()).doesNotContain(savedCaches(node).resolve("KeyCache-g.db").toString());

        withPermissions(hcdCaches, "---------", () -> {
            DsePreflightTest.Run unlisted = assertReady(node, "--saved-caches-dir", hcdCaches.toString());
            assertThat(unlisted.codes(Finding.Severity.WARNING)).containsExactly("SAVED_CACHES_UNREADABLE");
            assertThat(unlisted.messages("SAVED_CACHES_UNREADABLE"))
            .isEqualTo("cannot list the saved caches directory " + hcdCaches);
        });

        Path missing = node.root.resolve("no-saved-caches");
        DsePreflightTest.Run noDirectory = assertReady(node, "--saved-caches-dir", missing.toString());
        assertThat(noDirectory.codes(Finding.Severity.WARNING)).containsExactly("SAVED_CACHES_DIRECTORY_MISSING");
        assertThat(noDirectory.messages("SAVED_CACHES_DIRECTORY_MISSING"))
        .isEqualTo("no saved caches directory at " + missing);

        Path json = temporaryFolder.getRoot().toPath().resolve("misuse.json");
        DsePreflightTest.Run inspection = DsePreflightTest.run(json, node.args("--saved-caches-dir",
                                                                               hcdCaches.toString()));
        assertThat(inspection.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(inspection.err).startsWith("--saved-caches-dir applies only to --rollback-check");
        DsePreflightTest.Run paxos = DsePreflightTest.run(json, node.args("--paxos-rollback", "--saved-caches-dir",
                                                                          hcdCaches.toString()));
        assertThat(paxos.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(paxos.err).startsWith("--saved-caches-dir does not apply to --paxos-rollback");
    }

    // ---- in place ----

    /** The tables of system and system_schema the check takes as DSE 5.1.51's are those its system_schema defines. */
    @Test
    public void theLocalTablesOfDse51AreThoseItsSchemaDefines() throws IOException
    {
        Dse51NodeFixture node = Dse51NodeFixture.create(temporaryFolder.newFolder().toPath().toRealPath());
        Map<String, Set<String>> tables = new TreeMap<>();
        DseTableReader.readBig(List.of(new File(node.data)), "system_schema", "tables", KEYSPACES_KEY,
                               List.of("table_name"),
                               (row, cells) -> tables.computeIfAbsent(row.getString("keyspace_name"),
                                                                      k -> new TreeSet<>())
                                                     .add(row.getString("table_name")));
        assertThat(tables.get("system")).isEqualTo(Dse51RollbackInspection.DSE_51_SYSTEM_TABLES);
        assertThat(tables.get("system_schema"))
        .containsExactlyInAnyOrderElementsOf(Dse51RollbackInspection.DSE_51_SCHEMA_TABLES);
    }

    /**
     * In place, the node HCD 2.0 left at its drain can go back without the snapshot, which is neither checked nor
     * kept: the sstables of system and system_schema, DSE's and the one HCD 2.0 wrote, are those DSE 5.1.51 reads; the
     * same files are removed, nothing of the node is written.
     */
    @Test
    public void aNodeWrittenByHcdInDse51ModeIsReadyInPlace() throws IOException
    {
        Dse51NodeFixture node = node();
        Map<String, String> before = node.fingerprint();
        DsePreflightTest.Run run = assertReady(node, "--in-place");
        assertThat(node.fingerprint()).as("the node's files after the run").isEqualTo(before);
        assertThat(run.codes(Finding.Severity.WARNING)).isEmpty();
        assertThat(run.findings("SNAPSHOT")).isEmpty();
        assertThat(run.report.inputs).containsEntry("rollback", "in place");
        Path marker = node.metadata.resolve(DseUpgradeMarker.FILE_NAME);
        assertThat(listed(run, "kept")).containsExactly(hints(node).toString(), marker.toString());
        assertThat(listed(run, "to_remove"))
        .containsExactly(node.commitLog.resolve(SEGMENT).toString(),
                         savedCaches(node).resolve("KeyCache-g.db").toString());
        assertThat(run.out).startsWith("DSE 5.1 rollback check of this node, in place (")
                           .contains("Result: READY (0 blocking, 0 warnings, ");
        assertThat(assertReady(node).report.inputs).doesNotContainKey("rollback");

        try (Stream<Path> paths = Files.walk(node.data))
        {
            for (Path snapshots : (Iterable<Path>) paths.filter(p -> p.getFileName().toString().equals("snapshots"))
                                                        .collect(Collectors.toList())::iterator)
                deleteTree(snapshots);
        }
        assertReady(node, "--in-place");
        assertBlocked(node, "SNAPSHOT_MISSING");
    }

    /**
     * In place, an sstable of system or system_schema whose header DSE 5.1.51's definition of its table does not
     * describe refuses the rollback: a column the table lacks, a column of another type, another partition key or
     * clustering, a header that cannot be read. The restore of the snapshot replaces them.
     */
    @Test
    public void inPlaceRefusesSSTablesOfTheLocalKeyspacesDse51DoesNotDescribe() throws IOException
    {
        Dse51NodeFixture node = node();
        String refused = "sstables of system and system_schema whose serialization header DSE 5.1's definition " +
                         "of their table does not match: ";

        Path local = tableDirectory(node, "system", "local");
        Path written = written(local, () -> node.writeRows(m -> m.unbuild()
                                                                  .addRegularColumn("broadcast_port",
                                                                                    Int32Type.instance)
                                                                  .build(),
                                                           "system", "local", List.of("key"), List.of(),
                                                           row("local").with("broadcast_port", 7000)));
        assertThat(assertBlocked(node, "SSTABLE_HEADER", "--in-place").messages("SSTABLE_HEADER"))
        .isEqualTo(refused + "system.local " + written.getFileName() + " (column broadcast_port, which DSE 5.1 " +
                   "does not have)");
        assertReady(node);
        deleteSSTable(written);

        Path keyspaces = tableDirectory(node, "system_schema", "keyspaces");
        written = written(keyspaces, () -> node.writeRows(m -> rebuilt(m, c -> c.name.toString()
                                                                                   .equals("durable_writes")
                                                                                ? Int32Type.instance : c.type),
                                                          "system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                                                          row("hcd_ks").with("durable_writes", 1)));
        assertThat(assertBlocked(node, "SSTABLE_HEADER", "--in-place").messages("SSTABLE_HEADER"))
        .isEqualTo(refused + "system_schema.keyspaces " + written.getFileName() + " (column durable_writes of type " +
                   "int, where DSE 5.1 has boolean)");
        deleteSSTable(written);

        written = written(keyspaces, () -> node.writeRows(m -> rebuilt(m, c -> c.isPartitionKey() ? BytesType.instance
                                                                                                   : c.type),
                                                          "system_schema", "keyspaces", KEYSPACES_KEY, List.of(),
                                                          row(ByteBufferUtil.bytes("hcd_ks"))
                                                          .with("durable_writes", true)));
        assertThat(assertBlocked(node, "SSTABLE_HEADER", "--in-place").messages("SSTABLE_HEADER"))
        .isEqualTo(refused + "system_schema.keyspaces " + written.getFileName() + " (partition key blob, where DSE " +
                   "5.1 has text)");
        deleteSSTable(written);

        Path tables = tableDirectory(node, "system_schema", "tables");
        written = written(tables, () -> node.writeRows(m -> rebuilt(m, c -> c.isClusteringColumn() ? BytesType.instance
                                                                                                    : c.type),
                                                       "system_schema", "tables", KEYSPACES_KEY,
                                                       List.of("table_name"),
                                                       row("hcd_ks", ByteBufferUtil.bytes("t")).with("comment", "")));
        assertThat(assertBlocked(node, "SSTABLE_HEADER", "--in-place").messages("SSTABLE_HEADER"))
        .isEqualTo(refused + "system_schema.tables " + written.getFileName() + " (clustering blob, where DSE 5.1 " +
                   "has text)");
        deleteSSTable(written);

        written = written(tables, () -> node.writeRows(m -> rebuilt(m, c -> c.isClusteringColumn()
                                                                            ? ReversedType.getInstance(c.type)
                                                                            : c.type),
                                                       "system_schema", "tables", KEYSPACES_KEY,
                                                       List.of("table_name"),
                                                       row("hcd_ks", "t").with("comment", "")));
        assertThat(assertBlocked(node, "SSTABLE_HEADER", "--in-place").messages("SSTABLE_HEADER"))
        .isEqualTo(refused + "system_schema.tables " + written.getFileName() + " (clustering text DESC, where DSE " +
                   "5.1 has text)");

        // not an sstable of the table: under backups or a snapshot
        for (String directory : List.of("backups", "snapshots/" + TAG))
        {
            Path moved = Files.createDirectories(tables.resolve(directory));
            for (Path file : components(written))
                Files.copy(file, moved.resolve(file.getFileName()));
        }
        deleteSSTable(written);
        assertReady(node, "--in-place");

        // in a second data directory
        Path second = node.root.resolve("var").resolve("data2").resolve("system_schema").resolve(tables.getFileName());
        Files.createDirectories(second);
        written = written(tables, () -> node.writeRows(m -> rebuilt(m, c -> c.isClusteringColumn() ? BytesType.instance
                                                                                                    : c.type),
                                                       "system_schema", "tables", KEYSPACES_KEY,
                                                       List.of("table_name"),
                                                       row("hcd_ks", ByteBufferUtil.bytes("t")).with("comment", "")));
        for (Path file : components(written))
            Files.move(file, second.resolve(file.getFileName()));
        assertThat(assertBlocked(node, "SSTABLE_HEADER", "--in-place", "--data-dir", node.data.toString(),
                                 "--data-dir", second.getParent().getParent().toString()).messages("SSTABLE_HEADER"))
        .isEqualTo(refused + "system_schema.tables " + written.getFileName() + " (clustering blob, where DSE 5.1 " +
                   "has text)");

        // system.peers, which the check in place reads for its headers only
        Path peers = tableDirectory(node, "system", "peers");
        List<Path> corrupt = corrupt(peers);
        try
        {
            assertThat(assertBlocked(node, "SSTABLE_HEADER", "--in-place").messages("SSTABLE_HEADER"))
            .startsWith(refused + "system.peers me-900300-big-Data.db (its serialization header cannot be read: ");
        }
        finally
        {
            for (Path file : corrupt)
                Files.delete(file);
        }

        // system.local and system.paxos, which it also reads (the node has never written to system.paxos)
        String paxos = "paxos-" + TableId.forSystemTable("system", "paxos").toHexString();
        Files.createDirectories(node.data.resolve("system").resolve(paxos));
        for (String table : List.of("local", "paxos"))
        {
            String code = table.toUpperCase() + "_UNREADABLE";
            corrupt = corrupt(tableDirectory(node, "system", table));
            try
            {
                DsePreflightTest.Run unreadable = run(node, "--in-place");
                assertThat(unreadable.codes(Finding.Severity.BLOCKING))
                .as("%s%s", unreadable.out, unreadable.err)
                .containsExactlyInAnyOrder("SSTABLE_HEADER", code);
                assertThat(unreadable.messages(code))
                .startsWith("cannot read system." + table + " of the data directories: ");
            }
            finally
            {
                for (Path file : corrupt)
                    Files.delete(file);
            }
        }
        assertReady(node, "--in-place");
    }

    /** The components of an sstable of {@code directory} whose serialization header cannot be read. */
    private static List<Path> corrupt(Path directory) throws IOException
    {
        return List.of(Files.write(directory.resolve("me-900300-big-Data.db"), new byte[0]),
                       Files.write(directory.resolve("me-900300-big-TOC.txt"), new byte[0]),
                       Files.write(directory.resolve("me-900300-big-Statistics.db"), new byte[]{ 0, 0, 0, 7 }));
    }

    /**
     * In place, the files of this software's own tables of system and system_schema are removed, not checked; their
     * snapshots and backups stay, and so do the files of another directory of a table DSE 5.1.51 does not have. The
     * rollback from the snapshot does not list them: its restore moves them out.
     */
    @Test
    public void inPlaceRemovesTheTablesDse51DoesNotHave() throws IOException
    {
        Dse51NodeFixture node = node();
        Path peersV2 = node.data.resolve("system").resolve("peers_v2-" + TableId.forSystemTable("system", "peers_v2")
                                                                               .toHexString());
        Path paxosRepairState = node.data.resolve("system").resolve("_paxos_repair_state");
        Files.createDirectories(peersV2.resolve("snapshots").resolve(TAG));
        Files.createDirectories(paxosRepairState);
        // not sstables of DSE 5.1.51's tables: not checked, even unreadable
        List<String> removed = new ArrayList<>();
        for (String component : List.of("Data.db", "Statistics.db", "TOC.txt"))
        {
            Path file = peersV2.resolve("me-1-big-" + component);
            Files.write(file, new byte[]{ 0, 0, 0, 7 });
            removed.add(file.toString());
        }
        Files.write(peersV2.resolve("snapshots").resolve(TAG).resolve("me-1-big-Data.db"), new byte[0]);
        Path ballot = Files.write(paxosRepairState.resolve("ballot.meta"), new byte[]{ 1 });
        removed.add(0, ballot.toString());
        // the directory of a legacy schema table of DSE 5.1
        String legacy = "schema_keyspaces-" + TableId.forSystemTable("system", "schema_keyspaces").toHexString();
        Files.write(Files.createDirectories(node.data.resolve("system").resolve(legacy)).resolve("notes.txt"),
                    new byte[]{ 1 });

        Path columnMasks = node.data.resolve("system_schema").resolve("column_masks-" +
                                                                      TableId.forSystemTable("system_schema",
                                                                                             "column_masks")
                                                                             .toHexString());
        removed.add(Files.write(Files.createDirectories(columnMasks).resolve("me-1-big-TOC.txt"), new byte[0])
                         .toString());
        // in a second data directory
        Path second = node.root.resolve("var").resolve("data2");
        Path secondPeersV2 = Files.createDirectories(second.resolve("system").resolve(peersV2.getFileName()));
        removed.add(Files.write(secondPeersV2.resolve("me-2-big-TOC.txt"), new byte[0]).toString());
        String[] dataDirectories = { "--data-dir", node.data.toString(), "--data-dir", second.toString() };

        DsePreflightTest.Run run = assertReady(node, "--data-dir", node.data.toString(), "--data-dir",
                                               second.toString(), "--in-place");
        removed.add(0, node.commitLog.resolve(SEGMENT).toString());
        removed.add(savedCaches(node).resolve("KeyCache-g.db").toString());
        assertThat(listed(run, "to_remove")).containsExactlyInAnyOrderElementsOf(removed);
        assertThat(listed(assertReady(node, dataDirectories), "to_remove"))
        .containsExactly(node.commitLog.resolve(SEGMENT).toString(),
                         savedCaches(node).resolve("KeyCache-g.db").toString());

        // in place the note lists every path, the commit log segments and saved caches after the own tables
        List<String> many = new ArrayList<>();
        try
        {
            for (int i = 0; i < NodeInspector.LISTED + 1; i++)
                many.add(Files.write(paxosRepairState.resolve("ballot-" + i + ".meta"), new byte[]{ 1 }).toString());
            DsePreflightTest.Run manyFiles = assertReady(node, "--in-place");
            assertThat(listed(manyFiles, "to_remove")).containsAll(many);
            assertThat(manyFiles.messages("ROLLBACK_REMOVES"))
            .doesNotContain(" more")
            .contains(many.get(NodeInspector.LISTED), node.commitLog.resolve(SEGMENT).toString(),
                      savedCaches(node).resolve("KeyCache-g.db").toString());
        }
        finally
        {
            for (String file : many)
                Files.deleteIfExists(Path.of(file));
        }
        // the rollback from the snapshot lists the first paths and counts the others, which its JSON report lists
        List<Path> caches = new ArrayList<>();
        try
        {
            for (int i = 0; i < NodeInspector.LISTED + 1; i++)
                caches.add(Files.write(savedCaches(node).resolve("KeyCache-" + i + ".db"), new byte[]{ 1 }));
            DsePreflightTest.Run cut = assertReady(node);
            assertThat(listed(cut, "to_remove")).hasSize(NodeInspector.LISTED + 3);
            assertThat(cut.messages("ROLLBACK_REMOVES")).endsWith(" and 3 more");
        }
        finally
        {
            for (Path file : caches)
                Files.deleteIfExists(file);
        }

        withPermissions(paxosRepairState, "---------", () -> {
            // the scan of the data directories reports it too, as UNREADABLE_INPUT
            DsePreflightTest.Run unlisted = run(node, "--in-place");
            assertThat(unlisted.exitCode).as("%s%s", unlisted.out, unlisted.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
            assertThat(unlisted.codes(Finding.Severity.BLOCKING)).contains("OWN_TABLES_UNREADABLE");
            assertThat(unlisted.messages("OWN_TABLES_UNREADABLE"))
            .isEqualTo("cannot list the directories of this software's own tables, whose files the rollback " +
                       "removes: " + paxosRepairState);
        });
    }

    /**
     * In place, an SAI index of system_schema.indexes, which DSE 5.1.51 cannot load, refuses the rollback: by its
     * class or its alias; the restore of the snapshot replaces it. DSE's own indexes pass.
     */
    @Test
    public void inPlaceRefusesAnSaiIndex() throws IOException
    {
        Dse51NodeFixture node = node();
        List<String> indexesKey = List.of("table_name", "index_name");
        // DSE's own custom index, which passes
        Map<String, String> custom = new TreeMap<>();
        DseTableReader.readBig(List.of(new File(node.data)), "system_schema", "indexes", KEYSPACES_KEY, indexesKey,
                               (row, cells) -> {
            if (row.has("options"))
                custom.put(row.getString("keyspace_name") + '.' + row.getString("table_name") + '.' +
                           row.getString("index_name"),
                           row.getFrozenMap("options", UTF8Type.instance, UTF8Type.instance).get("class_name"));
        });
        assertThat(custom).containsExactly(Map.entry("test_ks.sasi_t.sasi_t_v",
                                                     "org.apache.cassandra.index.sasi.SASIIndex"));
        assertReady(node, "--in-place");

        Path indexes = tableDirectory(node, "system_schema", "indexes");
        Path written = written(indexes, () -> node.writeRows("system_schema", "indexes", KEYSPACES_KEY, indexesKey,
                                                             saiIndex("t_v_idx", "org.apache.cassandra.index.sai." +
                                                                                 "StorageAttachedIndex"),
                                                             saiIndex("t_w_idx", "sai"),
                                                             saiIndex("t_x_idx", "SAI"),
                                                             saiIndex("t_y_idx", "StorageAttachedIndex")));
        assertThat(assertBlocked(node, "SAI_INDEXES", "--in-place").messages("SAI_INDEXES"))
        .isEqualTo("SAI indexes in system_schema.indexes, whose class DSE 5.1 does not have: hcd_ks.t.t_v_idx, " +
                   "hcd_ks.t.t_w_idx, hcd_ks.t.t_x_idx, hcd_ks.t.t_y_idx");
        assertReady(node);
        deleteSSTable(written);
        assertReady(node, "--in-place");

        // a system_schema.indexes that cannot be read: DSE's last sstable of the table cut short
        Path data = indexes.resolve("me-6-big-Data.db");
        Files.write(data, Arrays.copyOf(Files.readAllBytes(data), 7));
        assertThat(assertBlocked(node, "SCHEMA_UNREADABLE", "--in-place").messages("SCHEMA_UNREADABLE"))
        .matches(Pattern.quote("cannot read system_schema.indexes of the data directories: CorruptBlockException: (") +
                 // the check reads a scratch copy of the table
                 ".*/system_schema/indexes-[0-9a-f]{32}/me-6-big-Data\\.db" +
                 Pattern.quote("): corruption detected, chunk at 0 of length 3 has mismatched checksums. Expected " +
                               "15863552, but calculated -622307659"));
    }

    /** A custom index of {@code hcd_ks.t} named {@code name} of class {@code className}. */
    private static DseNodeFixture.SchemaRow saiIndex(String name, String className)
    {
        return row("hcd_ks", "t", name).with("kind", "CUSTOM")
                                       .with("options", Map.of("class_name", className, "target", "v"));
    }

    /** In place, a table directory of system or system_schema whose files cannot be listed refuses the rollback. */
    @Test
    public void inPlaceRefusesATableItCannotList() throws IOException
    {
        Dse51NodeFixture node = node();
        Path local = tableDirectory(node, "system", "local");
        withPermissions(local, "---------", () -> {
            DsePreflightTest.Run run = run(node, "--in-place");
            assertThat(run.exitCode).as("%s%s", run.out, run.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
            assertThat(run.messages("SSTABLE_HEADER"))
            .startsWith("sstables of system and system_schema whose serialization header DSE 5.1's definition " +
                        "of their table does not match: system.local " + local.getFileName() + " (its files cannot " +
                        "be listed: ");
        });
    }

    /**
     * In place, definitions of system and system_schema in system_schema that are not DSE 5.1.51's refuse the
     * rollback: one of a table DSE 5.1.51 does not have, which this software writes outside the mode; none for a
     * table of DSE 5.1.51 with sstables; a system_schema.columns that cannot be read.
     */
    @Test
    public void inPlaceRefusesDefinitionsOfTheLocalKeyspacesNotDse51s() throws IOException
    {
        Dse51NodeFixture node = node();
        List<String> columnsKey = List.of("table_name", "column_name");
        Path columns = tableDirectory(node, "system_schema", "columns");
        Path written = written(columns, () -> node.writeRows("system_schema", "columns", KEYSPACES_KEY, columnsKey,
                                                             row("system", "peers_v2", "peer")
                                                             .with("kind", "partition_key")
                                                             .with("position", 0)
                                                             .with("type", "inet")
                                                             .with("clustering_order", "none")
                                                             .with("column_name_bytes", ByteBufferUtil.bytes("peer"))));
        // the sstables are then not checked against the definitions: one DSE 5.1.51 does not describe is not reported
        Path local = tableDirectory(node, "system", "local");
        Path undescribed = written(local, () -> node.writeRows(m -> m.unbuild()
                                                                       .addRegularColumn("broadcast_port",
                                                                                         Int32Type.instance)
                                                                       .build(),
                                                                "system", "local", List.of("key"), List.of(),
                                                                row("local").with("broadcast_port", 7000)));
        assertThat(assertBlocked(node, "SCHEMA_DEFINITIONS", "--in-place").messages("SCHEMA_DEFINITIONS"))
        .isEqualTo("system_schema defines tables of system and system_schema DSE 5.1 does not have, so its " +
                   "definitions of these keyspaces were written by this software: system.peers_v2");
        assertReady(node);
        deleteSSTable(written);
        // without the foreign definition, that sstable is reported
        assertThat(assertBlocked(node, "SSTABLE_HEADER", "--in-place").messages("SSTABLE_HEADER"))
        .isEqualTo("sstables of system and system_schema whose serialization header DSE 5.1's definition of " +
                   "their table does not match: system.local " + undescribed.getFileName() + " (column " +
                   "broadcast_port, which DSE 5.1 does not have)");
        deleteSSTable(undescribed);

        List<DseNodeFixture.SchemaRow> localColumns = new ArrayList<>();
        DseTableReader.readBig(List.of(new File(node.data)), "system_schema", "columns", KEYSPACES_KEY, columnsKey,
                               (row, cells) -> {
                                   if (row.getString("keyspace_name").equals("system") &&
                                       row.getString("table_name").equals("local"))
                                       localColumns.add(row("system", "local", row.getString("column_name")));
                               });
        assertThat(localColumns).isNotEmpty();
        written = written(columns, () -> node.deleteRows("system_schema", "columns", KEYSPACES_KEY, columnsKey,
                                                         localColumns.toArray(new DseNodeFixture.SchemaRow[0])));
        List<String> localSSTables = new ArrayList<>();
        try (Stream<Path> files = Files.list(tableDirectory(node, "system", "local")))
        {
            files.map(f -> f.getFileName().toString()).filter(f -> f.endsWith("-Data.db")).sorted()
                 .forEach(f -> localSSTables.add("system.local " + f + " (no definition of the table in " +
                                                 "system_schema)"));
        }
        assertThat(localSSTables).isNotEmpty();
        assertThat(assertBlocked(node, "SSTABLE_HEADER", "--in-place").messages("SSTABLE_HEADER"))
        .isEqualTo("sstables of system and system_schema whose serialization header DSE 5.1's definition of " +
                   "their table does not match: " + String.join(", ", localSSTables));
        deleteSSTable(written);

        try (Stream<Path> files = Files.list(columns))
        {
            for (Path data : (Iterable<Path>) files.filter(f -> f.toString().endsWith("-Data.db"))::iterator)
                Files.write(data, Arrays.copyOf(Files.readAllBytes(data), 7));
        }
        assertThat(assertBlocked(node, "SCHEMA_UNREADABLE", "--in-place").messages("SCHEMA_UNREADABLE"))
        .startsWith("cannot read system_schema.columns of the data directories: ");
    }

    /**
     * In place, DSE 5.1.51 starts on the node's system.local, whose release version it parses as the version it
     * upgrades from: a version with a build suffix refuses the rollback in place, as does a data directory without the
     * node's data.
     */
    @Test
    public void inPlaceRefusesASystemLocalDse51CannotStartOn() throws IOException
    {
        Dse51NodeFixture node = node();
        Path local = tableDirectory(node, "system", "local");
        Path written = written(local, () -> node.writeRows("system", "local", List.of("key"), List.of(),
                                                           row("local").with("release_version",
                                                                             "5.0.7.0-b403a0a6069c")));
        assertThat(assertBlocked(node, "RELEASE_VERSION", "--in-place").messages("RELEASE_VERSION"))
        .isEqualTo("system.local records the release version 5.0.7.0-b403a0a6069c, which DSE 5.1 cannot parse " +
                   "at its start");
        assertReady(node);
        deleteSSTable(written);
        written = written(local, () -> node.writeRows("system", "local", List.of("key"), List.of(),
                                                      row("local").with("release_version", "5.0.7.0-SNAPSHOT")));
        assertReady(node, "--in-place");
        deleteSSTable(written);
        // none: DSE 5.1.51 starts as on a new node
        written = written(local, () -> node.writeRows("system", "local", List.of("key"), List.of(),
                                                      row("local").with("release_version", null)));
        assertReady(node, "--in-place");
        deleteSSTable(written);

        Path empty = temporaryFolder.newFolder().toPath();
        DsePreflightTest.Run elsewhere = run(node, "--in-place", "--data-dir", empty.toString());
        assertThat(elsewhere.exitCode).as("%s%s", elsewhere.out, elsewhere.err).isEqualTo(DsePreflight.EXIT_BLOCKED);
        assertThat(elsewhere.codes(Finding.Severity.BLOCKING)).contains("NODE_DATA_MISSING");
        assertThat(elsewhere.findings("NODE_DATA_MISSING")).extracting(f -> f.message)
        .containsExactly("no row of system.local in [" + empty + "], so they do not hold this node's data",
                         "no definition of the tables of system and system_schema in system_schema.columns of [" +
                         empty + "], so they do not hold this node's data");

        Path columns = tableDirectory(node, "system_schema", "columns");
        Path aside = Files.move(columns, temporaryFolder.newFolder().toPath().resolve(columns.getFileName()));
        try
        {
            DsePreflightTest.Run withoutColumns = run(node, "--in-place");
            assertThat(withoutColumns.codes(Finding.Severity.BLOCKING))
            .as("%s%s", withoutColumns.out, withoutColumns.err)
            .containsExactly("NODE_DATA_MISSING");
            assertThat(withoutColumns.messages("NODE_DATA_MISSING"))
            .isEqualTo("no definition of the tables of system and system_schema in system_schema.columns of [" +
                       node.data + "], so they do not hold this node's data");
        }
        finally
        {
            Files.move(aside, columns);
        }

        deleteTree(local);
        DsePreflightTest.Run withoutLocal = run(node, "--in-place");
        assertThat(withoutLocal.codes(Finding.Severity.BLOCKING)).as("%s%s", withoutLocal.out, withoutLocal.err)
                                                                 .containsExactly("NODE_DATA_MISSING");
        assertThat(withoutLocal.messages("NODE_DATA_MISSING"))
        .isEqualTo("no row of system.local in [" + node.data + "], so they do not hold this node's data");
    }

    /** The release versions DSE 5.1.51's CassandraVersion parses, as its jar does. */
    @Test
    public void theReleaseVersionsDse51Parses()
    {
        // it strips the first -SNAPSHOT, wherever it is
        for (String version : List.of("5.0.7.0", "5.0.7.0-SNAPSHOT", "3.11.3.5151", "4.0.11.0", "5.0.7", "5.0",
                                      "5.0.7-SNAPSHOT-abc"))
            assertThat(Dse51RollbackInspection.isDse51Version(version)).as(version).isTrue();
        for (String version : List.of("5.0.7.0-b403a0a6069c", "5.0.7.0-SNAPSHOT-b403a0a6069c", "5.0.7.0-abc", "5",
                                      "5.0.x", "five"))
            assertThat(Dse51RollbackInspection.isDse51Version(version)).as(version).isFalse();
    }

    /** --in-place is an option of the rollback check, which then takes no snapshot. */
    @Test
    public void inPlaceIsAnOptionOfTheCheckWithoutASnapshot() throws IOException
    {
        Dse51NodeFixture node = node();
        DsePreflightTest.Run withSnapshot = run(node, "--in-place", "--snapshot", TAG);
        assertThat(withSnapshot.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(withSnapshot.err).startsWith("--snapshot does not apply to --rollback-check --in-place\n");
        Path json = temporaryFolder.getRoot().toPath().resolve("misuse.json");
        DsePreflightTest.Run inspection = DsePreflightTest.run(json, node.args("--in-place"));
        assertThat(inspection.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(inspection.err).startsWith("--in-place applies only to --rollback-check\n");
        DsePreflightTest.Run paxos = DsePreflightTest.run(json, node.args("--paxos-rollback", "--in-place"));
        assertThat(paxos.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(paxos.err).startsWith("--in-place does not apply to --paxos-rollback\n");
        // without --json, which the copy of the truncation records does not take
        ByteArrayOutputStream truncation = new ByteArrayOutputStream();
        assertThat(DsePreflight.run(node.args("--truncation-records", "--in-place"),
                                    new PrintStream(new ByteArrayOutputStream()),
                                    new PrintStream(truncation, true, StandardCharsets.UTF_8)))
        .isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(truncation.toString(StandardCharsets.UTF_8))
        .startsWith("--in-place does not apply to --truncation-records\n");
        DsePreflightTest.Run aggregate = DsePreflightTest.run(json, "--aggregate",
                                                              temporaryFolder.newFolder().toString(), "--in-place");
        assertThat(aggregate.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(aggregate.err).startsWith("--in-place does not apply to --aggregate\n");
    }

    /** The aggregate takes no report of the check: it is unreadable as a node report. */
    @Test
    public void theAggregateRefusesTheReportOfTheCheck() throws IOException
    {
        Dse51NodeFixture node = node();
        Path reports = temporaryFolder.newFolder("reports").toPath();
        String[] args = node.rollbackCheckArgs("--json", reports.resolve("rollback.json").toString());
        assertThat(DsePreflight.run(args, new PrintStream(new ByteArrayOutputStream()),
                                    new PrintStream(new ByteArrayOutputStream())))
        .isEqualTo(DsePreflight.EXIT_READY);
        ClusterAggregate.AggregateReport aggregate = ClusterAggregate.aggregate(reports);
        assertThat(aggregate.result).isEqualTo(NodeReport.BLOCKED);
        assertThat(aggregate.findings).filteredOn(f -> f.code.equals("UNREADABLE_REPORT"))
                                      .singleElement()
                                      .satisfies(f -> assertThat(f.message).contains("rollback.json (not a node " +
                                                                                     "report"));
        assertThat(aggregate.reportsRead).isZero();
    }

    /** The check is for a node going back to DSE 5.1: on a DSE 6 node it is a usage error. */
    @Test
    public void refusesADse6Node() throws IOException
    {
        DseNodeFixture node = DseNodeFixture.create(temporaryFolder.newFolder().toPath());
        DsePreflightTest.Run run = DsePreflightTest.run(temporaryFolder.getRoot().toPath().resolve("dse6.json"),
                                                        "--rollback-check", "--dse-home", node.dseHome.toString(),
                                                        "--metadata-dir", node.metadata.toString(),
                                                        "--data-dir", node.data.toString());
        assertThat(run.exitCode).isEqualTo(DsePreflight.EXIT_ERROR);
        assertThat(run.err).isEqualTo("--rollback-check applies to nodes rolled back to DSE 5.1 only, and this node " +
                                      "is inspected as a DSE 6 node\n");
        assertThat(run.out).isEmpty();
        assertThat(run.report).isNull();
    }
}
