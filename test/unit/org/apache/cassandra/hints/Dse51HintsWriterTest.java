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

package org.apache.cassandra.hints;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.BufferClusteringBound;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIteratorSerializer;
import org.apache.cassandra.db.rows.UnfilteredSerializer;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tools.dsepreflight.Dse51HintsFileCheck;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CounterId;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The hints files of {@code storage_compatibility_mode: DSE_5_1}: hints version 1, mutations at messaging version 11,
 * as DSE 5.1.51 reads them. Written by the node's own path, a file is named after its descriptor, has DSE 5.1.51's
 * descriptor layout, its entries back to back and the two companions; its hints round-trip at 11, and the rollback
 * check accepts it. A hint the files cannot hold (a time past 2038, a size above what the buffer takes) is refused,
 * counted and logged. In the other modes nothing changes; after the flag drop the files are read at 10 and delivered.
 */
public class Dse51HintsWriterTest extends CQLTester
{
    private static final long PAST_2038 = CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L;
    private static final int V11 = MessagingService.VERSION_3014;

    private StorageCompatibilityMode storageModeBefore;
    private ParameterizedClass compressionBefore;
    private final List<HintsService> services = new ArrayList<>();
    private final List<UUID> hosts = new ArrayList<>();

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Before
    public void save()
    {
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        compressionBefore = DatabaseDescriptor.getHintsCompression();
    }

    @After
    public void restore() throws Exception
    {
        for (HintsService service : services)
            if (!service.isShutDown())
                service.shutdownBlocking();
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        DatabaseDescriptor.setHintsCompression(compressionBefore);
        for (UUID host : hosts)
            for (Path file : filesOf(host))
                Files.delete(file);
        // the node's own service again, once the files of the tests are gone
        if (!services.isEmpty())
            HintsService.instance = new HintsService(HintsEndpointProvider.instance::isAlive);
    }

    private static void dse51Mode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
    }

    private UUID newHost()
    {
        UUID host = UUID.randomUUID();
        hosts.add(host);
        return host;
    }

    /** A hints service on the node's hints directory, its targets down, in place of the node's own. */
    private HintsService newService() throws Exception
    {
        if (!HintsService.instance.isShutDown())
            HintsService.instance.shutdownBlocking();
        HintsService service = new HintsService(host -> false);
        services.add(service);
        HintsService.instance = service;
        return service;
    }

    private static List<Path> filesOf(UUID host) throws IOException
    {
        try (Stream<Path> files = Files.list(DatabaseDescriptor.getHintsDirectory().toPath()))
        {
            return files.filter(f -> f.getFileName().toString().startsWith(host.toString()))
                        .sorted()
                        .collect(Collectors.toList());
        }
    }

    private static Path hintsFileOf(UUID host) throws IOException
    {
        List<Path> files = filesOf(host).stream()
                                        .filter(f -> f.getFileName().toString().endsWith(".hints") &&
                                                     !f.getFileName().toString().endsWith("-Statistics.hints"))
                                        .collect(Collectors.toList());
        assertThat(files).hasSize(1);
        return files.get(0);
    }

    private static byte[] serializedAt(Hint hint, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Hint.serializer.serialize(hint, out, version);
            return out.toByteArray();
        }
    }

    private static Hint deserializedAt(byte[] bytes, int version) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            Hint hint = Hint.serializer.deserialize(in, version);
            assertThat(in.available()).as("bytes left after a hint").isZero();
            return hint;
        }
    }

    /** The hints of a file, read as the dispatcher of the mode reads them, each serialized again at 11. */
    private static List<byte[]> readBack(Path file) throws IOException
    {
        List<byte[]> hints = new ArrayList<>();
        try (HintsReader reader = HintsReader.open(new File(file)))
        {
            assertThat(reader.descriptor().messagingVersion()).isEqualTo(V11);
            for (HintsReader.Page page : reader)
                for (Iterator<Hint> it = page.hintsIterator(); it.hasNext(); )
                    hints.add(serializedAt(it.next(), V11));
        }
        return hints;
    }

    /**
     * After the flag drop ({@code UPGRADING}, then {@code HCD_1}) a file of the mode is read at 10 and each hint,
     * encoded again at the current version, is the hint written: the node delivers the files of version 1 left.
     */
    private static void assertDeliveredAfterTheFlagDrop(Path file, List<Hint> written) throws IOException
    {
        StorageCompatibilityMode storageMode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.UPGRADING,
                                                         StorageCompatibilityMode.HCD_1))
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                List<byte[]> afterTheFlagDrop = new ArrayList<>();
                try (HintsReader reader = HintsReader.open(new File(file)))
                {
                    assertThat(reader.descriptor().messagingVersion()).isEqualTo(MessagingService.VERSION_30);
                    for (HintsReader.Page page : reader)
                        for (Iterator<ByteBuffer> buffers = page.buffersIterator(); buffers.hasNext(); )
                            try (DataInputBuffer in = new DataInputBuffer(buffers.next(), true))
                            {
                                Hint hint = Hint.serializer.deserialize(in, MessagingService.VERSION_30);
                                afterTheFlagDrop.add(serializedAt(hint, MessagingService.current_version));
                            }
                }
                List<byte[]> current = new ArrayList<>();
                for (Hint hint : written)
                    current.add(serializedAt(hint, MessagingService.current_version));
                assertThat(afterTheFlagDrop).as(mode.toString()).containsExactlyElementsOf(current);
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageMode);
        }
    }

    private static void assertAcceptedByTheRollbackCheck(Path file) throws IOException
    {
        Dse51HintsFileCheck.Outcome outcome = Dse51HintsFileCheck.check(file);
        assertThat(outcome.damaged).isNull();
        assertThat(outcome.unverified).isNull();
        assertThat(outcome.truncated).isNull();
    }

    private Mutation simpleMutation(int k)
    {
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), k)
                                                               .timestamp(FBUtilities.timestampMicros());
        builder.row(1).add("v", "v" + k);
        return builder.buildAsMutation();
    }

    @Test
    public void aFileWrittenInTheModeIsTheFileDse51Reads() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        dse51Mode();
        UUID host = newHost();
        HintsService service = newService();
        long now = FBUtilities.now().toEpochMilli();
        List<Hint> written = new ArrayList<>();
        for (int k = 0; k < 3; k++)
        {
            Hint hint = Hint.create(simpleMutation(k), now + k);
            assertThat(service.tryWrite(List.of(host), hint)).isTrue();
            written.add(hint);
        }
        service.shutdownBlocking(); // the drain: the buffers flushed, the writers closed

        Path file = hintsFileOf(host);
        HintsDescriptor descriptor = HintsDescriptor.readFromFileQuietly(file).orElseThrow();
        assertThat(file.getFileName().toString()).isEqualTo(descriptor.fileName())
                                                 .isEqualTo(host + "-" + descriptor.timestamp + "-1.hints");
        assertThat(descriptor.version).isEqualTo(HintsDescriptor.VERSION_30);
        assertThat(descriptor.parameters).isEmpty();
        assertThat(descriptor.messagingVersion()).isEqualTo(V11);
        // DSE 5.1.51's descriptor, byte for byte
        byte[] bytes = Files.readAllBytes(file);
        byte[] dse51Descriptor = Files.readAllBytes(DseFixtures.writeDse51HintsFile(folder.newFolder().toPath(), host,
                                                                                    descriptor.timestamp, List.of()));
        assertThat(Arrays.copyOf(bytes, dse51Descriptor.length)).isEqualTo(dse51Descriptor);

        // the entries back to back, nothing after the last one, each hint at 11
        List<byte[]> records = DseFixtures.hintsRecords(file);
        assertThat(records).hasSize(written.size());
        for (int i = 0; i < records.size(); i++)
            assertThat(records.get(i)).isEqualTo(serializedAt(written.get(i), V11));

        // the companions of DSE 5.1.51's writer: the file's CRC32 in lowercase hexadecimal, the count of hints
        CRC32 crc = new CRC32();
        crc.update(bytes);
        Path checksum = file.resolveSibling(descriptor.checksumFileName());
        assertThat(new String(Files.readAllBytes(checksum), StandardCharsets.US_ASCII))
        .isEqualTo(Integer.toHexString((int) crc.getValue()));
        Path statistics = file.resolveSibling(descriptor.statisticsFileName());
        assertThat(Files.readAllBytes(statistics)).isEqualTo(ByteBuffer.allocate(Long.BYTES)
                                                                       .putLong(written.size())
                                                                       .array());
        assertThat(filesOf(host)).containsExactlyInAnyOrder(file, checksum, statistics);
        assertThat(readBack(file)).containsExactlyElementsOf(records);
        assertAcceptedByTheRollbackCheck(file);
        assertDeliveredAfterTheFlagDrop(file, written);
    }

    /** The hints of DSE 5.1.51's file decode at 11 and encode at 10, and decode at 10 and encode at 11, alike. */
    @Test
    public void theHintsDse51WroteAtElevenEncodeAtTenAndViceVersaByteForByte() throws Throwable
    {
        Dse51Fixtures dse51 = DseFixtures.dse51();
        for (String statement : dse51.fixtureSchema())
            execute(statement);
        try
        {
            dse51Mode();
            List<byte[]> records = DseFixtures.hintsRecords(dse51.hintsFile());
            assertThat(records).hasSize(Dse51Fixtures.FIXTURE_HINTS);
            for (byte[] record : records)
            {
                // each encoded at the other version, as a mutation keeps the bytes it was decoded from for its version
                assertThat(serializedAt(deserializedAt(record, V11), MessagingService.VERSION_30)).isEqualTo(record);
                assertThat(serializedAt(deserializedAt(record, MessagingService.VERSION_30), V11)).isEqualTo(record);
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
            execute("DROP KEYSPACE IF EXISTS " + DseFixtures.FIXTURE_KEYSPACE);
        }
    }

    /** Collections, a static column, range tombstones, deletions, TTLs and a counter round-trip at 11. */
    @Test
    public void hintsOfEveryKindRoundTripThroughAFileOfTheMode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, s set<text>, l list<int>, " +
                    "m map<text, int>, st text static, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n counter)");
        TableMetadata counterMetadata = currentTableMetadata();
        dse51Mode();
        long timestamp = FBUtilities.timestampMicros();
        long nowInSec = FBUtilities.nowInSeconds();
        List<Mutation> mutations = new ArrayList<>();
        PartitionUpdate.SimpleBuilder collections = PartitionUpdate.simpleBuilder(metadata, 1)
                                                                   .timestamp(timestamp)
                                                                   .nowInSec(nowInSec);
        collections.row(1).add("s", Collections.singleton("a")).appendAll("l", List.of(1, 2))
                   .add("m", Map.of("x", 1));
        mutations.add(collections.buildAsMutation());
        PartitionUpdate.SimpleBuilder statics = PartitionUpdate.simpleBuilder(metadata, 2).timestamp(timestamp);
        statics.row().add("st", "static");
        statics.row(1).ttl(3600).add("v", "expiring");
        mutations.add(statics.buildAsMutation());
        PartitionUpdate.SimpleBuilder rowDeletion = PartitionUpdate.simpleBuilder(metadata, 3)
                                                                   .timestamp(timestamp)
                                                                   .nowInSec(nowInSec);
        rowDeletion.row(1).delete();
        rowDeletion.addRangeTombstone().start(2).end(4).inclStart();
        mutations.add(rowDeletion.buildAsMutation());
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(4));
        mutations.add(new Mutation(PartitionUpdate.fullPartitionDelete(metadata, key, timestamp, nowInSec)));
        ColumnMetadata n = counterMetadata.getColumn(ByteBuffer.wrap("n".getBytes(StandardCharsets.UTF_8)));
        DecoratedKey counterKey = counterMetadata.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ByteBuffer context = CounterContext.instance().createGlobal(CounterId.fromInt(1), 1, 5);
        mutations.add(new Mutation(PartitionUpdate.singleRowUpdate(counterMetadata, counterKey,
                                                                   BTreeRow.singleCellRow(Clustering.EMPTY,
                                                                                          BufferCell.live(n, timestamp,
                                                                                                          context)))));

        UUID host = newHost();
        HintsService service = newService();
        long now = FBUtilities.now().toEpochMilli();
        List<byte[]> expected = new ArrayList<>();
        List<Hint> written = new ArrayList<>();
        for (Mutation mutation : mutations)
        {
            Hint hint = Hint.create(mutation, now);
            assertThat(service.tryWrite(List.of(host), hint)).isTrue();
            written.add(hint);
            expected.add(serializedAt(hint, V11));
        }
        service.shutdownBlocking();
        Path file = hintsFileOf(host);
        assertThat(DseFixtures.hintsRecords(file)).containsExactlyElementsOf(expected);
        assertThat(readBack(file)).containsExactlyElementsOf(expected);
        assertDeliveredAfterTheFlagDrop(file, written);
    }

    /** A compressed file with each compressor and option DSE 5.1.51 builds a hints compressor with. */
    @Test
    public void compressedFilesWithEachCompressionDse51Builds() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        dse51Mode();
        String level = "lz4_high_compressor_level";
        List<ParameterizedClass> compressions =
        List.of(new ParameterizedClass("LZ4Compressor", Map.of()),
                new ParameterizedClass("org.apache.cassandra.io.compress.LZ4Compressor",
                                       Map.of("lz4_compressor_type", "fast")),
                new ParameterizedClass("LZ4Compressor", Map.of("lz4_compressor_type", "high", level, "1")),
                new ParameterizedClass("LZ4Compressor", Map.of("lz4_compressor_type", "high", level, "17")),
                new ParameterizedClass("SnappyCompressor", Map.of()),
                new ParameterizedClass("org.apache.cassandra.io.compress.DeflateCompressor", Map.of()));
        for (ParameterizedClass compression : compressions)
        {
            String className = compression.class_name;
            Map<String, String> options = compression.parameters;
            assertThat(Dse51HintsCompression.refusal(className, options)).isNull();
            DatabaseDescriptor.setHintsCompression(compression);
            UUID host = newHost();
            HintsService service = newService();
            List<byte[]> expected = new ArrayList<>();
            for (int k = 0; k < 40; k++)
            {
                Hint hint = Hint.create(simpleMutation(k), FBUtilities.now().toEpochMilli());
                assertThat(service.tryWrite(List.of(host), hint)).isTrue();
                expected.add(serializedAt(hint, V11));
                if (k == 19) // two flushes: at least two compressed blocks
                    service.flushAndFsyncBlockingly(List.of(host));
            }
            service.shutdownBlocking();
            Path file = hintsFileOf(host);
            HintsDescriptor descriptor = HintsDescriptor.readFromFileQuietly(file).orElseThrow();
            assertThat(descriptor.version).isEqualTo(HintsDescriptor.VERSION_30);
            assertThat(descriptor.isCompressed()).as(className).isTrue();
            Map<?, ?> written = (Map<?, ?>) descriptor.parameters.get(HintsDescriptor.COMPRESSION);
            assertThat(written.get(ParameterizedClass.CLASS_NAME)).isEqualTo(className);
            if (!options.isEmpty())
                assertThat(written.get(ParameterizedClass.PARAMETERS)).isEqualTo(options);
            assertThat(readBack(file)).as(className + " " + options).containsExactlyElementsOf(expected);
            assertAcceptedByTheRollbackCheck(file);
        }
    }

    /**
     * A compressed file whose hints include some larger than the write buffer (256 KiB), first in a flush and right
     * after another: every hint is read back, and the rollback check accepts the file.
     */
    @Test
    public void compressedFileWithHintsLargerThanTheWriteBuffer() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        dse51Mode();
        DatabaseDescriptor.setHintsCompression(new ParameterizedClass("LZ4Compressor", Map.of()));
        char[] large = new char[HintsWriteExecutor.WRITE_BUFFER_SIZE + 1024];
        Arrays.fill(large, 'x');
        UUID host = newHost();
        HintsService service = newService();
        List<byte[]> expected = new ArrayList<>();
        for (int k = 0; k < 20; k++)
        {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), k)
                                                                   .timestamp(FBUtilities.timestampMicros());
            builder.row(1).add("v", k < 2 || k == 19 ? new String(large) : "v" + k);
            Hint hint = Hint.create(builder.buildAsMutation(), FBUtilities.now().toEpochMilli());
            assertThat(service.tryWrite(List.of(host), hint)).isTrue();
            expected.add(serializedAt(hint, V11));
        }
        service.shutdownBlocking();
        Path file = hintsFileOf(host);
        assertThat(readBack(file)).containsExactlyElementsOf(expected);
        assertAcceptedByTheRollbackCheck(file);
    }

    private static Mutation rowMutation(TableMetadata metadata, DecoratedKey key, Row row)
    {
        return new Mutation(PartitionUpdate.singleRowUpdate(metadata, key, row));
    }

    /** Mutations holding a local deletion or expiration time past 2038, by where it is. */
    private Map<String, Mutation> past2038Mutations()
    {
        TableMetadata metadata = currentTableMetadata();
        ColumnMetadata v = metadata.getColumn(ByteBuffer.wrap("v".getBytes(StandardCharsets.UTF_8)));
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(1));
        Clustering<?> clustering = Clustering.make(Int32Type.instance.decompose(1));
        Map<String, Mutation> mutations = new LinkedHashMap<>();
        BufferCell tombstone = BufferCell.tombstone(v, 1000, PAST_2038);
        mutations.put("cell tombstone", rowMutation(metadata, key, BTreeRow.singleCellRow(clustering, tombstone)));
        BufferCell expiring = new BufferCell(v, 1000, 100, PAST_2038, UTF8Type.instance.decompose("x"), null);
        mutations.put("expiring cell", rowMutation(metadata, key, BTreeRow.singleCellRow(clustering, expiring)));
        LivenessInfo liveness = LivenessInfo.withExpirationTime(1000, 100, PAST_2038);
        mutations.put("row liveness", rowMutation(metadata, key, BTreeRow.noCellLiveRow(clustering, liveness)));
        PartitionUpdate.SimpleBuilder rowDeletion = PartitionUpdate.simpleBuilder(metadata, 1).timestamp(1000)
                                                                   .nowInSec(PAST_2038);
        rowDeletion.row(1).delete();
        mutations.put("row deletion", rowDeletion.buildAsMutation());
        PartitionUpdate.SimpleBuilder complexDeletion = PartitionUpdate.simpleBuilder(metadata, 1).timestamp(1000)
                                                                       .nowInSec(PAST_2038);
        complexDeletion.row(1).add("s", Collections.singleton("a"));
        mutations.put("complex deletion", complexDeletion.buildAsMutation());
        ColumnMetadata st = metadata.getColumn(ByteBuffer.wrap("st".getBytes(StandardCharsets.UTF_8)));
        BufferCell staticTombstone = BufferCell.tombstone(st, 1000, PAST_2038);
        mutations.put("static row", rowMutation(metadata, key, BTreeRow.singleCellRow(Clustering.STATIC_CLUSTERING,
                                                                                      staticTombstone)));
        mutations.put("partition deletion",
                      new Mutation(PartitionUpdate.fullPartitionDelete(metadata, key, 1000, PAST_2038)));
        Slice slice = Slice.make(BufferClusteringBound.inclusiveStartOf(Int32Type.instance.decompose(1)),
                                 BufferClusteringBound.inclusiveEndOf(Int32Type.instance.decompose(3)));
        mutations.put("range tombstone",
                      PartitionUpdate.simpleBuilder(metadata, 1)
                                     .addRangeTombstone(new RangeTombstone(slice, DeletionTime.build(1000, PAST_2038)))
                                     .buildAsMutation());
        return mutations;
    }

    /**
     * A hint with a time past 2038, wherever it is, is refused and counted; the hints around it are written. In each
     * DSE mode: the DSE 6 modes write their hints at 11 too.
     */
    @Test
    public void aHintWithATimePast2038IsRefusedAndCountedAndTheOthersAreWritten() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, s set<text>, st text static, PRIMARY KEY (k, c))");
        Map<String, Mutation> refused = past2038Mutations();
        for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.DSE_5_1,
                                                     StorageCompatibilityMode.DSE_6_8,
                                                     StorageCompatibilityMode.DSE_6_9))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            String counter = mode == StorageCompatibilityMode.DSE_5_1 ? Dse51Hints.REFUSED_HINT
                                                                      : Dse51Hints.REFUSED_HINT_DSE6;
            UUID host = newHost();
            List<UUID> others = new ArrayList<>();
            HintsService service = newService();
            long now = FBUtilities.now().toEpochMilli();
            Hint before = Hint.create(simpleMutation(10), now);
            assertThat(service.tryWrite(List.of(host), before)).isTrue();
            long count = DseCompatRefusals.count(counter);
            for (Map.Entry<String, Mutation> mutation : refused.entrySet())
            {
                UUID other = newHost();
                others.add(other);
                assertThat(service.tryWrite(List.of(host, other), Hint.create(mutation.getValue(), now)))
                .as(mode + ": " + mutation.getKey()).isFalse();
                assertThat(DseCompatRefusals.count(counter)).as(mode + ": " + mutation.getKey()).isEqualTo(++count);
            }
            Hint after = Hint.create(simpleMutation(11), now);
            assertThat(service.tryWrite(List.of(host), after)).isTrue();
            service.shutdownBlocking();
            assertThat(DseFixtures.hintsRecords(hintsFileOf(host))).as(mode.name())
            .containsExactly(serializedAt(before, V11), serializedAt(after, V11));
            for (UUID other : others)
                assertThat(filesOf(other)).as(mode.name()).isEmpty();
        }
    }

    /** A mutation above the size the mutation caches its bytes under, with a time past 2038, is refused too. */
    @Test
    public void aLargeHintWithATimePast2038IsRefused() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, 1).timestamp(1000);
        char[] large = new char[2 * 1024 * 1024];
        Arrays.fill(large, 'x');
        builder.row(1).add("v", new String(large));
        PartitionUpdate.SimpleBuilder deletion = PartitionUpdate.simpleBuilder(metadata, 1).timestamp(1000)
                                                                .nowInSec(PAST_2038);
        deletion.row(2).delete();
        Mutation mutation = Mutation.merge(List.of(builder.buildAsMutation(), deletion.buildAsMutation()));
        dse51Mode();
        Hint hint = Hint.create(mutation, FBUtilities.now().toEpochMilli());
        // above the limit under which a mutation caches its bytes, so the check serializes it in full
        assertThat(Hint.serializer.serializedSize(hint, V11))
        .isGreaterThan(CassandraRelevantProperties.CACHEABLE_MUTATION_SIZE_LIMIT.getLong());
        UUID host = newHost();
        HintsService service = newService();
        long count = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        assertThat(service.tryWrite(List.of(host), hint)).isFalse();
        assertThat(DseCompatRefusals.count(Dse51Hints.REFUSED_HINT)).isEqualTo(count + 1);
        service.shutdownBlocking();
        assertThat(filesOf(host)).isEmpty();
    }

    /** A hint larger at 11 than the buffer takes is refused; one of that size is not; the buffer's own limit. */
    @Test
    public void aHintAboveTheLargestTheBufferTakesIsRefused() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        dse51Mode();
        Hint hint = Hint.create(simpleMutation(1), FBUtilities.now().toEpochMilli());
        int size = (int) Hint.serializer.serializedSize(hint, V11);
        assertThat(Dse51Hints.refusal(hint, size)).isNull();
        Dse51Hints.Refusal refusal = Dse51Hints.refusal(hint, size - 1);
        assertThat(refusal.counted).isEqualTo(Dse51Hints.REFUSED_LARGE_HINT);
        assertThat(refusal.reason).isEqualTo("its size at messaging version 11, " + size + " bytes, is above " +
                                             (size - 1));
        int bufferSize = 1024;
        int largest = new HintsBufferPool(bufferSize, (buffer, pool) -> {}).maxHintSize();
        assertThat(largest).isEqualTo(bufferSize / 2 - HintsBuffer.ENTRY_OVERHEAD_SIZE);
        HintsBuffer buffer = HintsBuffer.create(bufferSize);
        try
        {
            buffer.allocate(largest).close();
            assertThatThrownBy(() -> buffer.allocate(largest + 1)).isInstanceOf(IllegalArgumentException.class);
        }
        finally
        {
            buffer.free();
        }
    }

    /** Through the write: a mutation of 17 MiB, above the largest hint of the node's buffers (32 MiB), is refused. */
    @Test
    public void aHintLargerThanTheBufferTakesIsRefusedByTheWrite() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), 1)
                                                               .timestamp(1000);
        char[] large = new char[17 * 1024 * 1024];
        Arrays.fill(large, 'x');
        builder.row(1).add("v", new String(large));
        Mutation mutation = builder.buildAsMutation();
        dse51Mode();
        UUID host = newHost();
        HintsService service = newService();
        long large2038 = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        long largeCount = DseCompatRefusals.count(Dse51Hints.REFUSED_LARGE_HINT);
        assertThat(service.tryWrite(List.of(host), Hint.create(mutation, FBUtilities.now().toEpochMilli()))).isFalse();
        assertThat(DseCompatRefusals.count(Dse51Hints.REFUSED_LARGE_HINT)).isEqualTo(largeCount + 1);
        assertThat(DseCompatRefusals.count(Dse51Hints.REFUSED_HINT)).isEqualTo(large2038);
        service.shutdownBlocking();
        assertThat(filesOf(host)).isEmpty();
    }

    /** The WARN, at most once a minute per reason: the targets, the tables, the reason; every refusal counted. */
    @Test
    public void theRefusalIsLoggedAtMostOnceAMinute() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, s set<text>, st text static, PRIMARY KEY (k, c))");
        Mutation mutation = past2038Mutations().get("cell tombstone");
        String table = currentTableMetadata().toString();
        dse51Mode();
        UUID host = newHost();
        HintsService service = newService();
        Logger logger = (Logger) LoggerFactory.getLogger(Dse51Hints.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        Hint small = Hint.create(simpleMutation(1), FBUtilities.now().toEpochMilli());
        long refused = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        long[] clock = { Clock.Global.nanoTime() + 3_600_000_000_000L };
        NoSpamLogger.unsafeSetClock(() -> clock[0]);
        try
        {
            Hint hint = Hint.create(mutation, FBUtilities.now().toEpochMilli());
            assertThat(service.tryWrite(List.of(host), hint)).isFalse();
            assertThat(service.tryWrite(List.of(host), hint)).isFalse();
            // the other reason, within the same minute, is logged on its own
            assertThat(Dse51Hints.refuse(List.of(host), small, 1)).isTrue();
            clock[0] += 61_000_000_000L;
            assertThat(service.tryWrite(List.of(host), hint)).isFalse();
        }
        finally
        {
            NoSpamLogger.unsafeSetClock(Clock.Global::nanoTime);
            logger.detachAppender(appender);
        }
        String expected = "DSE 5.1 compatibility mode: a hint for [" + host + "] of [" + table + "] was not stored: " +
                          "DSE compatibility mode: local deletion time " + PAST_2038 + " is past 2038 and cannot " +
                          "be serialized at messaging version 11, whose deletion times are 32-bit; repair the tables";
        long smallSize = Hint.serializer.serializedSize(small, V11);
        String large = "DSE 5.1 compatibility mode: a hint for [" + host + "] of [" + table + "] was not stored: its " +
                       "size at messaging version 11, " + smallSize + " bytes, is above 1; repair the tables";
        assertThat(appender.list).extracting(ILoggingEvent::getLevel).containsOnly(Level.WARN);
        assertThat(appender.list).extracting(ILoggingEvent::getFormattedMessage)
                                 .containsExactly(expected, large, expected);
        assertThat(DseCompatRefusals.count(Dse51Hints.REFUSED_HINT)).isEqualTo(refused + 3);
    }

    /** In the other storage modes nothing is checked: the same hint is stored, at the mode's own version. */
    @Test
    public void outsideTheModeTheSameHintIsStored() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, s set<text>, st text static, PRIMARY KEY (k, c))");
        Mutation mutation = past2038Mutations().get("cell tombstone");
        long refused = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.HCD_1, StorageCompatibilityMode.UPGRADING,
                                                     StorageCompatibilityMode.NONE))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            UUID host = newHost();
            HintsService service = newService();
            assertThat(service.tryWrite(List.of(host), Hint.create(mutation, FBUtilities.now().toEpochMilli())))
            .isTrue();
            service.shutdownBlocking();
            HintsDescriptor descriptor = HintsDescriptor.readFromFileQuietly(hintsFileOf(host)).orElseThrow();
            assertThat(descriptor.version)
            .isEqualTo(HintsDescriptor.hintsVersionFromMessagingVersion(mode.storageMessagingVersion()));
            assertThat(DseFixtures.hintsRecords(hintsFileOf(host))).hasSize(1);
        }
        assertThat(DseCompatRefusals.count(Dse51Hints.REFUSED_HINT)).isEqualTo(refused);
    }

    /**
     * A LIVE complex deletion is written at 11 as the delta DSE 5.1 adds to the header's minimum to get its LIVE, so
     * DSE 5.1 stores no deletion for an appended collection. The hint is sized at 11, the messaging version of the
     * file, and refused only above that size. After the flag drop the hint is read at 10, LIVE, and encoded at 12 as
     * the same hint is outside the DSE modes.
     */
    @Test
    public void aLiveComplexDeletionIsLiveForDse51AndAfterTheFlagDrop() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s set<text>, l list<int>, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        ColumnMetadata set = metadata.getColumn(ByteBuffer.wrap("s".getBytes(StandardCharsets.UTF_8)));
        ColumnMetadata list = metadata.getColumn(ByteBuffer.wrap("l".getBytes(StandardCharsets.UTF_8)));
        long nowInSec = FBUtilities.nowInSeconds();
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, 1)
                                                               .timestamp(FBUtilities.timestampMicros())
                                                               .nowInSec(nowInSec);
        // the set replaced, a complex deletion; the list appended to, its complex deletion LIVE
        builder.row(1).noPrimaryKeyLivenessInfo().add("s", Collections.singleton("a")).appendAll("l", List.of(1));
        Mutation mutation = builder.buildAsMutation();
        dse51Mode();
        UUID host = newHost();
        HintsService service = newService();
        Hint hint = Hint.create(mutation, FBUtilities.now().toEpochMilli());
        assertThat(service.tryWrite(List.of(host), hint)).isTrue();
        service.shutdownBlocking();

        // the entry read as DSE 5.1 reads it: creation time, gc grace, the mutation's update count, table id, header
        byte[] record = DseFixtures.hintsRecords(hintsFileOf(host)).get(0);
        try (DataInputBuffer in = new DataInputBuffer(record))
        {
            in.readLong();
            in.readUnsignedVInt32();
            assertThat(in.readUnsignedVInt32()).isEqualTo(1);
            TableId.deserialize(in);
            DeserializationHelper.Flag flag = DeserializationHelper.Flag.FROM_REMOTE;
            UnfilteredRowIteratorSerializer.Header partition =
            UnfilteredRowIteratorSerializer.serializer.deserializeHeader(metadata, null, in, V11, flag);
            Dse51DeletionTimeReader dse51 = new Dse51DeletionTimeReader(partition.sHeader, metadata);
            Row read = (Row) UnfilteredSerializer.serializer.deserialize(in, dse51,
                                                                         new DeserializationHelper(metadata, V11,
                                                                                                   flag),
                                                                         BTreeRow.sortedBuilder());
            // in column order: the list's, then the set's
            assertThat(dse51.localDeletionTimes).containsExactly(Integer.MAX_VALUE, (int) nowInSec);
            assertThat(read.getComplexColumnData(list).complexDeletion().isLive()).isTrue();
        }

        long at11 = Hint.serializer.serializedSize(hint, V11);
        assertThat(record.length).as("the stored length").isEqualTo(at11);
        // a hint whose size counts the 32-bit delta of a LIVE complex deletion is refused only above that size
        assertThat(Dse51Hints.refusal(hint, (int) at11)).isNull();
        assertThat(Dse51Hints.refusal(hint, (int) at11 - 1).counted).isEqualTo(Dse51Hints.REFUSED_LARGE_HINT);

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        byte[] at12Bytes = serializedAt(hint, MessagingService.VERSION_40);
        Hint afterTheFlagDrop = deserializedAt(record, MessagingService.VERSION_30);
        Row row = afterTheFlagDrop.mutation().getPartitionUpdates().iterator().next()
                                  .getRow(Clustering.make(Int32Type.instance.decompose(1)));
        assertThat(row.getComplexColumnData(list).complexDeletion().isLive()).isTrue();
        assertThat(row.getComplexColumnData(set).complexDeletion().isLive()).isFalse();
        assertThat(serializedAt(afterTheFlagDrop, MessagingService.VERSION_40)).isEqualTo(at12Bytes);
    }

    /**
     * Reads deletion times as DSE 5.1 does: a 32-bit delta added to the header's 32-bit minimum, LIVE only with the
     * timestamp {@code Long.MIN_VALUE} and {@code Integer.MAX_VALUE}; records the local deletion times read.
     */
    private static class Dse51DeletionTimeReader extends SerializationHeader
    {
        final List<Integer> localDeletionTimes = new ArrayList<>();

        Dse51DeletionTimeReader(SerializationHeader header, TableMetadata metadata)
        {
            super(header.isForSSTable(), metadata, header.columns(), header.stats());
        }

        @Override
        public DeletionTime readDeletionTime(DataInputPlus in) throws IOException
        {
            long markedForDeleteAt = readTimestamp(in);
            int localDeletionTime = (int) in.readUnsignedVInt() + (int) stats().minLocalDeletionTime;
            localDeletionTimes.add(localDeletionTime);
            return markedForDeleteAt == Long.MIN_VALUE && localDeletionTime == Integer.MAX_VALUE
                   ? DeletionTime.LIVE
                   : DeletionTime.build(markedForDeleteAt, localDeletionTime);
        }
    }
}
