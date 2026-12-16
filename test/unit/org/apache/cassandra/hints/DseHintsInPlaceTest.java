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

import java.io.DataOutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.exceptions.UnknownTableException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * DSE 6 hints files dispatched in place in {@code DSE_6}: the catalog loads a {@code <host>-<ts>-v1.hints} file
 * (descriptor version -1), the dispatcher decodes its hints at {@link MessagingService#VERSION_DSE_68} and sends them
 * at the target's version capped by the storage mode's ({@link MessagingService#VERSION_3014} for a DSE 6 peer,
 * {@link MessagingService#VERSION_40} for a peer of this software). Hints of tables or columns unknown here are skipped
 * with one WARN per file; the file and its companions are deleted once delivered, and left as DSE wrote them when not.
 */
public class DseHintsInPlaceTest extends CQLTester
{
    private static final TableId NODESYNC_STATUS = TableId.fromUUID(DseFixtures.NODESYNC_STATUS_TABLE_ID);
    // a record's size, after the header of an unparameterized file (version, timestamp, host id, length, crc, {}, crc)
    private static final int FIRST_RECORD_SIZE_OFFSET = 4 + 8 + 16 + 4 + 4 + 2 + 4;
    /**
     * How far the clock of the rate-limited WARNs is ahead: an hour more for each run, so that every run sees them.
     * The statements of HintsDispatcher's NoSpamLogger keep deadlines hours ahead for the rest of the JVM: a test
     * that counts them shifts the clock in the same way.
     */
    private static final AtomicLong noSpamClockShift = new AtomicLong();

    // the DSE 6 mode freezes the schema: the tests create theirs in it
    private static WithProperties allowDdl;

    private StorageCompatibilityMode modeBefore;
    private DurationSpec.LongMillisecondsBound timeoutBefore;
    private InetAddressAndPort peer;
    private UUID hostId;
    private final List<Throwable> errors = new CopyOnWriteArrayList<>();
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeClass
    public static void createAuthKeyspace()
    {
        allowDdl = new WithProperties().set(CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
        SchemaTestUtil.addOrUpdateKeyspace(AuthKeyspace.metadata(), true);
    }

    @AfterClass
    public static void restoreDdlFreeze()
    {
        allowDdl.close();
    }

    @Before
    public void setUp() throws Exception
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        timeoutBefore = DatabaseDescriptor.getRawConfig().hints_request_timeout;
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        hostId = UUID.randomUUID();
        peer = InetAddressAndPort.getByName("127.0.0.85");
        StorageService.instance.getTokenMetadata().updateHostId(hostId, peer);
        if (!HintsService.instance.isShutDown())
            HintsService.instance.shutdownBlocking();
        appender.list.clear();
        appender.start();
        logger(HintsDispatcher.class).addAppender(appender);
        logger(HintsDispatchExecutor.class).addAppender(appender);
        logger(HintsDescriptor.class).addAppender(appender);
    }

    @After
    public void tearDown() throws Throwable
    {
        logger(HintsDispatcher.class).detachAppender(appender);
        logger(HintsDispatchExecutor.class).detachAppender(appender);
        logger(HintsDescriptor.class).detachAppender(appender);
        MockMessagingService.cleanup();
        HintsService.instance.shutdownBlocking();
        HintsService.instance.deleteAllHints();
        HintsService.instance = new HintsService(HintsEndpointProvider.instance::isAlive);
        StorageService.instance.getTokenMetadata().removeEndpoint(peer);
        MessagingService.instance().versions.reset(peer);
        DatabaseDescriptor.getRawConfig().hints_request_timeout = timeoutBefore;
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        execute("DROP KEYSPACE IF EXISTS " + DseFixtures.FIXTURE_KEYSPACE);
    }

    @Test
    public void dse6865HintsAreDeliveredToADse6Peer() throws Throwable
    {
        assertDelivered(DseVersion.DSE_6_8_65, MessagingService.VERSION_3014);
    }

    @Test
    public void dse6926HintsAreDeliveredToADse6Peer() throws Throwable
    {
        assertDelivered(DseVersion.DSE_6_9_26, MessagingService.VERSION_3014);
    }

    @Test
    public void dse6865HintsAreDeliveredToAnUpgradedPeer() throws Throwable
    {
        assertDelivered(DseVersion.DSE_6_8_65, MessagingService.VERSION_40);
    }

    @Test
    public void dse6926HintsAreDeliveredToAnUpgradedPeer() throws Throwable
    {
        assertDelivered(DseVersion.DSE_6_9_26, MessagingService.VERSION_40);
    }

    /** A file DSE was still writing when it stopped has no companions: delivered all the same, silently. */
    @Test
    public void aDseFileWithoutItsStatisticsIsDelivered() throws Throwable
    {
        assertDelivered(DseVersion.DSE_6_8_65, MessagingService.VERSION_40, false);
    }

    /** Not acknowledged: the DSE file stays, byte for byte, as DSE wrote it (a rollback finds it whole). */
    @Test
    public void undeliveredHintsLeaveTheDseFileUntouched() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = writeDseFile(DseVersion.DSE_6_8_65);
        byte[] before = Files.readAllBytes(dseFile);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_40);
        DatabaseDescriptor.getRawConfig().hints_request_timeout = new DurationSpec.LongMillisecondsBound("200ms");
        HintsStore store = startService();
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ)).dontReply();

        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);

        assertThat(spy.messagesIntercepted()).isPositive();
        assertThat(store.hasFiles()).isTrue();
        assertThat(Files.readAllBytes(dseFile)).isEqualTo(before);
        assertCompanionsKept(dseFile);
    }

    /** The WARN of skipped hints repeats after a minute, the WARN for a DSE 6 node not acknowledging after ten. */
    @Test
    public void skippedAndUnacknowledgedHintsWarningsKeepTheirIntervals() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        writeDseFile(DseVersion.DSE_6_8_65);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_3014);
        DatabaseDescriptor.getRawConfig().hints_request_timeout = new DurationSpec.LongMillisecondsBound("200ms");
        HintsStore store = startService();
        MockMessagingService.when(verb(HINT_REQ)).dontReply();
        AtomicLong now = new AtomicLong(nanoTime() + noSpamClockShift.addAndGet(TimeUnit.HOURS.toNanos(1)));
        NoSpamLogger.unsafeSetClock(now::get);
        try
        {
            HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);
            now.addAndGet(TimeUnit.MINUTES.toNanos(2));
            HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);
        }
        finally
        {
            NoSpamLogger.unsafeSetClock(Clock.Global::nanoTime);
        }

        assertThat(warnings()).filteredOn(w -> w.startsWith("Skipped ")).hasSize(2);
        assertThat(warnings()).filteredOn(w -> w.startsWith("Hints not acknowledged by DSE node " + peer + ": "))
                              .hasSize(1);
    }

    /** Not acknowledged by a DSE 6 peer: dispatched at version 11, so the WARN for DSE nodes is logged. */
    @Test
    public void undeliveredHintsToADse6PeerAreReported() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        writeDseFile(DseVersion.DSE_6_8_65);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_3014);
        DatabaseDescriptor.getRawConfig().hints_request_timeout = new DurationSpec.LongMillisecondsBound("200ms");
        HintsStore store = startService();
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ)).dontReply();
        AtomicLong now = new AtomicLong(nanoTime() + noSpamClockShift.addAndGet(TimeUnit.HOURS.toNanos(1)));
        NoSpamLogger.unsafeSetClock(now::get);
        try
        {
            HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);
        }
        finally
        {
            NoSpamLogger.unsafeSetClock(Clock.Global::nanoTime);
        }

        assertThat(spy.messagesIntercepted()).isPositive();
        assertThat(store.hasFiles()).isTrue();
        assertThat(warnings()).filteredOn(w -> w.startsWith("Hints not acknowledged by DSE node " + peer + ": "))
                              .hasSize(1);
    }

    /** A hint naming a column unknown here is skipped and counted; the other hints are delivered. */
    @Test
    public void hintsNamingAnUnknownColumnAreSkipped() throws Throwable
    {
        for (String statement : DseFixtures.fixtureSchema(DseVersion.DSE_6_8_65))
            execute(statement.replace(" n bigint,", ""));
        Path dseFile = writeDseFile(DseVersion.DSE_6_8_65);
        int decodable = 0;
        int unknownColumns = 0;
        int unknownTables = 0;
        for (byte[] record : DseFixtures.hintsRecords(dseFile))
        {
            try (DataInputBuffer in = new DataInputBuffer(record))
            {
                Hint.serializer.deserialize(in, MessagingService.VERSION_DSE_68);
                decodable++;
            }
            catch (UnknownTableException e)
            {
                unknownTables++;
            }
            catch (RuntimeException e)
            {
                assertThat(e.getMessage()).startsWith("Unknown column n ");
                unknownColumns++;
            }
        }
        assertThat(decodable).isPositive();
        assertThat(unknownColumns).isPositive();
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_40);
        HintsStore store = startService();
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                   .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));

        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);

        assertThat(spy.messagesIntercepted()).isEqualTo(decodable);
        assertThat(store.getCorruptedFilesNum()).isZero();
        assertThat(store.hasFiles()).isFalse();
        assertThat(dseFile).doesNotExist();
        assertThat(warnings()).containsExactly("Skipped " + unknownTables + " hints of unknown tables and " +
                                               unknownColumns + " of unknown columns in DSE 6 hints file " +
                                               dseFile.getFileName() + "; last: Unknown column n during " +
                                               "deserialization of " + DseFixtures.FIXTURE_KEYSPACE + ".t");
    }

    /**
     * A record whose size fails its checksum: the DSE file is marked corrupt and left as written, with one WARN; the
     * FSReadError does not leave the dispatch task, so it never reaches the disk failure policy.
     */
    @Test
    public void aDamagedDseFileIsMarkedCorruptAndLeftInPlace() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = writeDseFile(DseVersion.DSE_6_8_65);
        byte[] bytes = Files.readAllBytes(dseFile);
        bytes[FIRST_RECORD_SIZE_OFFSET + 3] ^= 1;
        Files.write(dseFile, bytes);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_40);
        HintsStore store = startService();
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                   .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));

        // an FSReadError thrown by the task would fail this future
        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);

        assertThat(spy.messagesIntercepted()).isZero();
        assertMarkedCorruptAndKept(store, dseFile, bytes, "java.io.IOException: Digest mismatch");
    }

    /**
     * A hint whose trailing checksum fails, between two hints that are delivered: the DSE file still holds a hint not
     * delivered, so it stays with its companions.
     */
    @Test
    public void aHintFailingItsChecksumKeepsTheDseFile() throws Throwable
    {
        assertAHintFailingItsChecksumKeepsTheDseFile(MessagingService.VERSION_40);
    }

    /** As {@link #aHintFailingItsChecksumKeepsTheDseFile()}, the hints dispatched to a DSE 6 peer (at version 11). */
    @Test
    public void aHintFailingItsChecksumKeepsTheDseFileOfADse6Peer() throws Throwable
    {
        assertAHintFailingItsChecksumKeepsTheDseFile(MessagingService.VERSION_3014);
    }

    private void assertAHintFailingItsChecksumKeepsTheDseFile(int peerVersion) throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = writeDseFile(DseVersion.DSE_6_8_65);
        List<byte[]> records = DseFixtures.hintsRecords(dseFile);
        List<Integer> known = knownRecords(records);
        assertThat(known).hasSizeGreaterThanOrEqualTo(3);
        int damaged = known.get(known.size() / 2);
        byte[] bytes = failTrailingChecksum(dseFile, records, damaged);
        MessagingService.instance().versions.set(peer, peerVersion);
        HintsStore store = startService();
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                   .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));

        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);

        assertThat(spy.messagesIntercepted()).isEqualTo(known.size() - 1);
        assertThat(dseFile).exists();
        assertKeptForAHintFailingItsChecksum(store, dseFile, bytes, recordOffset(records, damaged));
    }

    /**
     * A hints file of this software (version 1, as it writes in the DSE modes) with a hint failing its trailing
     * checksum keeps today's behaviour: the hint is dropped, the others delivered, and the file deleted.
     */
    @Test
    public void aHintFailingItsChecksumInAFileOfThisSoftwareIsDropped() throws Throwable
    {
        createTable(KEYSPACE, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableMetadata table = currentTableMetadata();
        HintsService.instance = new HintsService(id -> true);
        for (int k = 0; k < 3; k++)
        {
            Mutation mutation = new RowUpdateBuilder(table, FBUtilities.timestampMicros(), k).add("v", k).build();
            HintsService.instance.write(hostId, Hint.create(mutation, currentTimeMillis()));
        }
        HintsService.instance.shutdownBlocking();
        List<Path> written;
        try (Stream<Path> files = Files.list(DatabaseDescriptor.getHintsDirectory().toPath()))
        {
            written = files.filter(f -> f.getFileName().toString().startsWith(hostId.toString()) &&
                                        f.getFileName().toString().matches(".*-\\d+-\\d+\\.hints"))
                           .collect(Collectors.toList());
        }
        assertThat(written).hasSize(1);
        Path file = written.get(0);
        List<byte[]> hints = DseFixtures.hintsRecords(file);
        assertThat(hints).hasSize(3);
        failTrailingChecksum(file, hints, 1);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_40);
        HintsStore store = startService();
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                   .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));

        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);

        assertThat(spy.messagesIntercepted()).isEqualTo(2);
        assertThat(store.getCorruptedFilesNum()).isZero();
        assertThat(store.hasFiles()).isFalse();
        assertThat(file).doesNotExist();
        assertThat(warnings()).noneMatch(w -> w.startsWith("Marked "));
    }

    /**
     * The DSE file kept for a hint failing its checksum is set aside as corrupt: the next dispatch sends nothing, and
     * only the next start reads it again, sends the other hints once more and sets it aside again.
     */
    @Test
    public void theDseFileKeptForAHintFailingItsChecksumIsReadAgainOnlyAtTheNextStart() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = writeDseFile(DseVersion.DSE_6_8_65);
        List<byte[]> records = DseFixtures.hintsRecords(dseFile);
        List<Integer> known = knownRecords(records);
        int damaged = known.get(known.size() / 2);
        byte[] bytes = failTrailingChecksum(dseFile, records, damaged);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_40);
        HintsStore store = startService();
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                   .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));

        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);
        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);

        assertThat(spy.messagesIntercepted()).isEqualTo(known.size() - 1);
        assertThat(store.hasFiles()).isFalse();
        assertKeptForAHintFailingItsChecksum(store, dseFile, bytes, recordOffset(records, damaged));

        HintsService.instance.shutdownBlocking();
        appender.list.clear();
        HintsStore restarted = startService();
        HintsService.instance.dispatcherExecutor().dispatch(restarted).get(60, TimeUnit.SECONDS);

        assertThat(spy.messagesIntercepted()).isEqualTo(2 * (known.size() - 1));
        assertKeptForAHintFailingItsChecksum(restarted, dseFile, bytes, recordOffset(records, damaged));
    }

    /**
     * A hint failing its checksum in a page delivered by a dispatch that stops at a later page: the dispatch that
     * resumes from that page and delivers the rest still keeps the DSE file.
     */
    @Test
    public void aHintFailingItsChecksumBeforeAStoppedDispatchKeepsTheDseFile() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = writeDseFile(DseVersion.DSE_6_8_65);
        // the records written four more times, for a file of more than one page (512 KiB)
        byte[] written = Files.readAllBytes(dseFile);
        int recordsLength = written.length - FIRST_RECORD_SIZE_OFFSET;
        byte[] copies = Arrays.copyOf(written, FIRST_RECORD_SIZE_OFFSET + 5 * recordsLength);
        for (int i = 1; i < 5; i++)
            System.arraycopy(written, FIRST_RECORD_SIZE_OFFSET, copies, FIRST_RECORD_SIZE_OFFSET + i * recordsLength,
                             recordsLength);
        Files.write(dseFile, copies);
        assertThat(copies.length).isGreaterThan(512 << 10);
        List<byte[]> records = DseFixtures.hintsRecords(dseFile);
        List<Integer> known = knownRecords(records);
        byte[] bytes = failTrailingChecksum(dseFile, records, known.get(0));
        int damagedRecord = recordOffset(records, known.get(0));
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_40);
        DatabaseDescriptor.getRawConfig().hints_request_timeout = new DurationSpec.LongMillisecondsBound("200ms");
        HintsStore store = startService();
        // the last hint of the file is not acknowledged the first time it is sent
        int last = known.size() - 1;
        AtomicInteger sent = new AtomicInteger();
        Message<NoPayload> response = Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                   .respond((request, to) -> sent.incrementAndGet() == last ? null
                                                                                                           : response);

        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);
        assertThat(sent.get()).isEqualTo(last);
        assertThat(store.hasFiles()).isTrue();
        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);

        assertThat(spy.messagesIntercepted()).isGreaterThan(last).isLessThan(2 * last);
        assertThat(store.hasFiles()).isFalse();
        assertKeptForAHintFailingItsChecksum(store, dseFile, bytes, damagedRecord);
    }

    /** For a host not in the ring the DSE file stays as DSE wrote it: not delivered, not rewritten for other hosts. */
    @Test
    public void theDseFileOfAHostNotInTheRingStays() throws Throwable
    {
        createFixtureSchema(DseVersion.DSE_6_8_65);
        Path dseFile = writeDseFile(DseVersion.DSE_6_8_65);
        byte[] before = Files.readAllBytes(dseFile);
        HintsStore store = startService();
        StorageService.instance.getTokenMetadata().removeEndpoint(peer);
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                   .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));

        try
        {
            HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);

            assertThat(spy.messagesIntercepted()).isZero();
            assertThat(Files.readAllBytes(dseFile)).isEqualTo(before);
            assertCompanionsKept(dseFile);
            assertThat(warnings()).isEmpty();
        }
        finally
        {
            Files.deleteIfExists(dseFile);
            Files.deleteIfExists(companion(dseFile, ".crc32"));
            Files.deleteIfExists(companion(dseFile, "-Statistics.hints"));
        }
    }

    private void assertMarkedCorruptAndKept(HintsStore store, Path dseFile, byte[] bytes, String cause) throws Exception
    {
        assertThat(store.getCorruptedFilesNum()).isEqualTo(1);
        assertThat(Files.readAllBytes(dseFile)).isEqualTo(bytes);
        assertCompanionsKept(dseFile);
        assertThat(warnings()).hasSize(1);
        assertThat(warnings().get(0)).startsWith("Marked DSE 6 hints file " + dseFile.getFileName() +
                                                 " as corrupt, left in place: " + cause);
    }

    /**
     * Set aside as corrupt, with one WARN naming the record failing its checksum; the file and companions unchanged.
     */
    private void assertKeptForAHintFailingItsChecksum(HintsStore store, Path dseFile, byte[] bytes, int record)
    throws Exception
    {
        assertThat(store.getCorruptedFilesNum()).isEqualTo(1);
        assertThat(Files.readAllBytes(dseFile)).isEqualTo(bytes);
        assertCompanionsKept(dseFile);
        assertThat(warnings()).filteredOn(w -> w.startsWith("Marked "))
                              .containsExactly("Marked DSE 6 hints file " + dseFile.getFileName() + " as corrupt, " +
                                               "left in place: the hint at byte " + record + " failed its checksum " +
                                               "and was skipped, the rest of the file was dispatched");
    }

    /** Where the record of a hint, its size first, starts in a file of an unparameterized header. */
    private static int recordOffset(List<byte[]> records, int index)
    {
        int offset = FIRST_RECORD_SIZE_OFFSET;
        for (int i = 0; i < index; i++)
            offset += 4 + 4 + records.get(i).length + 4;
        return offset;
    }

    /** The indexes of the records of a table known here. */
    private static List<Integer> knownRecords(List<byte[]> records)
    {
        List<Integer> known = new ArrayList<>();
        for (int i = 0; i < records.size(); i++)
            if (Schema.instance.getTableMetadata(TableId.fromUUID(DseFixtures.hintTableId(records.get(i)))) != null)
                known.add(i);
        return known;
    }

    /** Flips a bit of the trailing checksum of a record of the hints file: the bytes of the file after the change. */
    private static byte[] failTrailingChecksum(Path dseFile, List<byte[]> records, int index) throws Exception
    {
        byte[] bytes = Files.readAllBytes(dseFile);
        // past the header, whose parameters' length follows the version, the timestamp and the host id
        int header = 4 + 8 + 16 + 4 + 4 + ByteBuffer.wrap(bytes).getInt(4 + 8 + 16) + 4;
        int offset = recordOffset(records, index) - FIRST_RECORD_SIZE_OFFSET + header + 4 + 4 +
                     records.get(index).length;
        bytes[offset + 3] ^= 1;
        Files.write(dseFile, bytes);
        return bytes;
    }

    private static void assertCompanionsKept(Path dseFile)
    {
        assertThat(companion(dseFile, ".crc32")).exists();
        assertThat(companion(dseFile, "-Statistics.hints")).exists();
    }

    private void assertDelivered(DseVersion version, int targetVersion) throws Throwable
    {
        assertDelivered(version, targetVersion, true);
    }

    /**
     * Every hint of a table known here reaches the peer, each read back from its message at the target's version; the
     * hints of the tables unknown here are counted in one WARN; the file and its companions go once delivered.
     */
    private void assertDelivered(DseVersion version, int targetVersion, boolean closed) throws Throwable
    {
        createFixtureSchema(version);
        Path dseFile = writeDseFile(version, closed);
        Path crc = companion(dseFile, ".crc32");
        Path stats = companion(dseFile, "-Statistics.hints");
        List<byte[]> records = DseFixtures.hintsRecords(dseFile);
        int expected = 0;
        for (byte[] record : records)
            if (Schema.instance.getTableMetadata(TableId.fromUUID(DseFixtures.hintTableId(record))) != null)
                expected++;
        assertThat(expected).isPositive();
        MessagingService.instance().versions.set(peer, targetVersion);

        HintsStore store = startService();
        HintsDescriptor descriptor = store.poll();
        assertThat(descriptor.version).isEqualTo(HintsDescriptor.VERSION_DSE_6);
        assertThat(descriptor.fileName()).isEqualTo(dseFile.getFileName().toString());
        assertThat(descriptor.statistics().totalCount()).isEqualTo(closed ? records.size() : 0);
        store.offerFirst(descriptor);

        Set<TableId> tables = ConcurrentHashMap.newKeySet();
        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ)).respond((request, to) -> {
            try
            {
                tables.add(roundTrip(request, targetVersion));
            }
            catch (Throwable t)
            {
                errors.add(t);
            }
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });

        HintsService.instance.dispatcherExecutor().dispatch(store).get(60, TimeUnit.SECONDS);

        assertThat(spy.messagesIntercepted()).isEqualTo(expected);
        if (!errors.isEmpty())
            throw errors.get(0);
        assertThat(tables).contains(TableId.fromUUID(DseFixtures.fixtureTableId(version)))
                          .doesNotContain(NODESYNC_STATUS);
        assertThat(store.hasFiles()).isFalse();
        assertThat(dseFile).doesNotExist();
        assertThat(crc).doesNotExist();
        assertThat(stats).doesNotExist();
        assertThat(appender.list).extracting(ILoggingEvent::getLevel).doesNotContain(Level.ERROR);
        int unknownTables = records.size() - expected;
        if (unknownTables == 0)
            assertThat(warnings()).isEmpty();
        else
            assertThat(warnings()).containsExactly("Skipped " + unknownTables + " hints of unknown tables and 0 of " +
                                                   "unknown columns in DSE 6 hints file " + dseFile.getFileName() +
                                                   "; last: none");
    }

    /** The hint as it travels at the target's version, read back: its table. */
    private static TableId roundTrip(Message<?> request, int version) throws Exception
    {
        byte[] bytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(request, out, version);
            bytes = out.toByteArray();
        }
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            Message<?> read = Message.serializer.deserialize(in, request.from(), version);
            assertThat(in.available()).isZero();
            HintMessage hint = (HintMessage) read.payload;
            return hint.hint.mutation().getPartitionUpdates().iterator().next().metadata().id;
        }
    }

    private HintsStore startService()
    {
        HintsService.instance = new HintsService(id -> true);
        HintsService.instance.resumeDispatch();
        HintsStore store = HintsService.instance.getCatalog().getNullable(hostId);
        assertThat(store).isNotNull();
        assertThat(store.hasFiles()).isTrue();
        return store;
    }

    /** The fixture hints for the test's host, created now, with the two companions DSE writes when it closes a file. */
    private Path writeDseFile(DseVersion version) throws Exception
    {
        return writeDseFile(version, true);
    }

    /** As {@link #writeDseFile(DseVersion)}; not {@code closed}: without companions, as a file DSE was writing. */
    private Path writeDseFile(DseVersion version, boolean closed) throws Exception
    {
        long now = currentTimeMillis();
        Path directory = DatabaseDescriptor.getHintsDirectory().toPath();
        Path file = DseFixtures.writeDseHintsFile(version, directory, hostId, now, now);
        if (closed)
        {
            Files.write(companion(file, ".crc32"), "00000000".getBytes());
            Path stats = companion(file, "-Statistics.hints");
            try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(stats)))
            {
                out.writeLong(DseFixtures.hintsRecords(file).size());
            }
        }
        return file;
    }

    private static Path companion(Path dseFile, String suffix)
    {
        String name = dseFile.getFileName().toString();
        return dseFile.resolveSibling(name.substring(0, name.length() - ".hints".length()) + suffix);
    }

    private void createFixtureSchema(DseVersion version) throws Throwable
    {
        for (String statement : DseFixtures.fixtureSchema(version))
            execute(statement);
    }

    private List<String> warnings()
    {
        return appender.list.stream()
                            .filter(event -> event.getLevel() == Level.WARN)
                            .map(ILoggingEvent::getFormattedMessage)
                            .collect(Collectors.toList());
    }

    private static Logger logger(Class<?> type)
    {
        return (Logger) LoggerFactory.getLogger(type);
    }
}
