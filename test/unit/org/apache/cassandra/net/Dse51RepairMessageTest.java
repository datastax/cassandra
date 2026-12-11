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

package org.apache.cassandra.net;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.MessagingMetrics;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * In DSE 5.1 compatibility mode the repair messages a DSE 5.1.51 coordinator sends ({@code REPAIR_MESSAGE}, the verb id
 * 32 of Apache Cassandra 3.x, which this software does not have) are refused when their payload is read: the inbound
 * handler keeps the connection open and reads the next message; those that ask for a failure response
 * ({@code CAL_BAC}) get one, an {@code INTERNAL_RESPONSE} with the request's id and the {@code FAIL} param, with which
 * the DSE 5.1 coordinator stops the repair at once; the others get none. The messages are those of the incremental
 * repair and of the full sequential one captured between DSE 5.1.51 nodes ({@link Dse51Fixtures#messages}); one split
 * over the frames of a large message is made from a captured {@code PREPARE_MESSAGE}. The same handler answers the read
 * of a Thrift client a DSE 5.1 coordinator forwards with a failure response; that read is the captured read of the
 * fixtures with Apache Cassandra 3.x's Thrift flag set, which no capture holds, and the captured reads of a table
 * restricted to rows, which carry DSE 5.1's row-level access control.
 */
public class Dse51RepairMessageTest
{
    private static final Dse51Fixtures DSE51 = DseFixtures.dse51();

    private StorageCompatibilityMode modeBefore;
    private final List<Pair<Message<?>, InetAddressAndPort>> sent = new CopyOnWriteArrayList<>();
    private final List<Message<?>> received = new CopyOnWriteArrayList<>();
    private final BiPredicate<Message<?>, InetAddressAndPort> outbound = (message, to) -> {
        sent.add(Pair.create(message, to));
        return false;
    };
    private final Predicate<Message<?>> inbound = message -> {
        received.add(message);
        return false;
    };

    @BeforeClass
    public static void init()
    {
        SchemaLoader.prepareServer();
        // test_ks.rlac as DSE 5.1.51 defined it, so that the captured reads find their table
        TableId id = TableId.fromUUID(Dse51Fixtures.RLAC_TABLE_ID);
        SchemaLoader.createKeyspace("test_ks", KeyspaceParams.simple(1),
                                    TableMetadata.builder("test_ks", "rlac", id)
                                                 .addPartitionKeyColumn("region", UTF8Type.instance)
                                                 .addClusteringColumn("id", Int32Type.instance)
                                                 .addRegularColumn("v", UTF8Type.instance));
    }

    @Before
    public void dse51Mode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        DseCompatRefusalsCounters.clear();
        MessagingService.instance().outboundSink.add(outbound);
        MessagingService.instance().inboundSink.add(inbound);
    }

    @After
    public void restore()
    {
        MessagingService.instance().outboundSink.remove(outbound);
        MessagingService.instance().inboundSink.remove(inbound);
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        DseCompatRefusalsCounters.clear();
    }

    @Test
    public void theIncrementalRepairIsAnsweredWithFailures() throws Throwable
    {
        theRepairIsAnsweredWithFailures("repair-incremental");
    }

    @Test
    public void theFullSequentialRepairIsAnsweredWithFailures() throws Throwable
    {
        theRepairIsAnsweredWithFailures("repair-full-sequential");
    }

    /**
     * Every captured repair message, sent to this node in one frame with the captured gossip ACK after it: the messages
     * with {@code CAL_BAC} are answered with a failure response each, the others with nothing, all are counted, and the
     * ACK after them is read and handed on.
     */
    private void theRepairIsAnsweredWithFailures(String file) throws Throwable
    {
        List<Dse51Fixtures.Message> repair = DSE51.messages(file);
        InetAddressAndPort coordinator = InetAddressAndPort.getByName(repair.get(0).from);
        List<byte[]> frame = new ArrayList<>();
        List<Long> expectingFailure = new ArrayList<>();
        for (Dse51Fixtures.Message message : repair)
        {
            assertThat(message.verb).isEqualTo("REPAIR_MESSAGE");
            frame.add(message.bytes);
            Message.Header header = header(message.bytes, coordinator);
            assertThat(header.verb).as(message.name).isEqualTo(Verb._DSE51_REPAIR);
            boolean callBack = message.name.equals("ANTICOMPACTION_REQUEST") || message.name.equals("PREPARE_MESSAGE")
                               || message.name.equals("SNAPSHOT");
            assertThat(header.callBackOnFailure()).as(message.name).isEqualTo(callBack);
            if (callBack)
                expectingFailure.add(header.id);
        }
        assertThat(expectingFailure).isNotEmpty();
        frame.add(DSE51.messages("gossip-digest-ack").get(0).bytes);

        process(coordinator, frame);

        List<Long> answered = new ArrayList<>();
        for (Pair<Message<?>, InetAddressAndPort> response : sent)
        {
            assertThat(response.right).isEqualTo(coordinator);
            assertFailureResponse(response.left);
            answered.add(response.left.id());
        }
        assertThat(answered).containsExactlyElementsOf(expectingFailure);
        assertThat(DseCompatRefusals.count(DseCompat.REFUSED_DSE51_REPAIR_MESSAGE)).isEqualTo(repair.size());
        awaitReceived(1);
        assertThat(received.get(0).verb()).isEqualTo(Verb.GOSSIP_DIGEST_ACK);
    }

    /**
     * A repair message too large for one frame (the frames of a large message, which do not hold it whole) is refused,
     * answered with a failure, as it asks for one, and counted; the connection reads the next message.
     */
    @Test
    public void aRepairMessageInSeveralFramesIsAnsweredWithAFailure() throws Throwable
    {
        Dse51Fixtures.Message prepare = DSE51.messages("repair-incremental").stream()
                                             .filter(m -> m.name.equals("PREPARE_MESSAGE"))
                                             .findFirst().orElseThrow();
        InetAddressAndPort coordinator = InetAddressAndPort.getByName(prepare.from);
        long id = header(prepare.bytes, coordinator).id;
        int payloadStart = prepare.bytes.length - payloadSize(prepare.bytes);
        byte[] first = Arrays.copyOfRange(prepare.bytes, 0, payloadStart + 1);
        byte[] rest = Arrays.copyOfRange(prepare.bytes, payloadStart + 1, prepare.bytes.length);
        byte[] ack = DSE51.messages("gossip-digest-ack").get(0).bytes;
        processFrames(coordinator, new FrameDecoder.IntactFrame(false, ShareableBytes.wrap(ByteBuffer.wrap(first))),
                      new FrameDecoder.IntactFrame(false, ShareableBytes.wrap(ByteBuffer.wrap(rest))),
                      new FrameDecoder.IntactFrame(true, ShareableBytes.wrap(ByteBuffer.wrap(ack))));
        awaitReceived(1);
        assertThat(received.get(0).verb()).isEqualTo(Verb.GOSSIP_DIGEST_ACK);
        assertThat(sent).hasSize(1);
        assertThat(sent.get(0).right).isEqualTo(coordinator);
        assertThat(sent.get(0).left.id()).isEqualTo(id);
        assertFailureResponse(sent.get(0).left);
        assertThat(DseCompatRefusals.count(DseCompat.REFUSED_DSE51_REPAIR_MESSAGE)).isEqualTo(1);
    }

    /**
     * The captured read of a DSE 5.1.51 coordinator, with Apache Cassandra 3.x's Thrift flag set: refused when it is
     * read, answered with a failure response, as it asks for one, and counted; the connection reads the next message.
     */
    @Test
    public void aThriftReadIsAnsweredWithAFailure() throws Throwable
    {
        Dse51Fixtures.Message read = DSE51.messages("rlac-read").get(0);
        byte[] thrift = Arrays.copyOf(read.bytes, read.bytes.length);
        InetAddressAndPort coordinator = InetAddressAndPort.getByName(read.from);
        Message.Header header = header(thrift, coordinator);
        assertThat(header.verb).isIn(Verb.READ_REQ, Verb.RANGE_REQ);
        assertThat(header.callBackOnFailure()).isTrue();
        // the payload: the kind of the command, then its flags
        int payloadStart = thrift.length - payloadSize(thrift);
        thrift[payloadStart + 1] |= 0x02;

        process(coordinator, List.of(thrift, DSE51.messages("gossip-digest-ack").get(0).bytes));
        awaitReceived(1);
        assertThat(sent).hasSize(1);
        assertThat(sent.get(0).right).isEqualTo(coordinator);
        assertThat(sent.get(0).left.id()).isEqualTo(header.id);
        assertFailureResponse(sent.get(0).left);
        assertThat(DseCompatRefusals.count(DseCompat.REFUSED_DSE51_THRIFT_READ)).isEqualTo(1);
    }

    /**
     * The captured reads of a table restricted to rows (RESTRICT ROWS), whose row filter holds DSE 5.1's row-level
     * access control as a user expression: refused when read, never served without it, answered with a failure
     * response each, as they ask for one, and counted; the connection reads the next message.
     */
    @Test
    public void theReadsWithRowLevelAccessControlAreAnsweredWithFailures() throws Throwable
    {
        List<Dse51Fixtures.Message> reads = DSE51.messages("rlac-read");
        InetAddressAndPort coordinator = InetAddressAndPort.getByName(reads.get(0).from);
        List<byte[]> frame = new ArrayList<>();
        List<Long> ids = new ArrayList<>();
        for (Dse51Fixtures.Message read : reads)
        {
            frame.add(read.bytes);
            ids.add(header(read.bytes, coordinator).id);
        }
        frame.add(DSE51.messages("gossip-digest-ack").get(0).bytes);

        process(coordinator, frame);
        awaitReceived(1);
        List<Long> answered = new ArrayList<>();
        for (Pair<Message<?>, InetAddressAndPort> response : sent)
        {
            assertThat(response.right).isEqualTo(coordinator);
            assertFailureResponse(response.left);
            answered.add(response.left.id());
        }
        assertThat(answered).containsExactlyElementsOf(ids);
        assertThat(DseCompatRefusals.count(DseCompat.REFUSED_DSE51_RLAC_READ)).isEqualTo(reads.size());
    }

    /** Outside DSE_5_1 the verb id 32 is not one of the pre-4.0 dialect: the header fails, as before. */
    @Test
    public void outsideTheModeTheVerbIdIsRefused() throws Throwable
    {
        byte[] prepare = DSE51.messages("repair-incremental").get(0).bytes;
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.1");
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        assertThatThrownBy(() -> header(prepare, peer))
        .isInstanceOf(Message.InvalidPre40MessageException.class)
        .hasMessageContaining("verb id 32, not a verb of the pre-4.0 dialect");
        assertThat(DseCompatRefusals.count(DseCompat.REFUSED_DSE51_REPAIR_MESSAGE)).isZero();
    }

    /** Outside DSE_5_1 the verb id 32 is unknown at 4.0 and later too, as before; the stub verb has no metrics. */
    @Test
    public void outsideTheModeVerbId32IsUnknown()
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.NONE,
                                                                             StorageCompatibilityMode.DSE_6_8 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThatThrownBy(() -> Verb.fromId(32)).as(mode.name())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Unknown verb id 32");
        }
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThat(Verb.fromId(32)).isSameAs(Verb._DSE51_REPAIR);
        // a refused message records its wait latency, so only a fresh instance tells
        assertThat(new MessagingMetrics().internalLatency).doesNotContainKey(Verb._DSE51_REPAIR);
    }

    private static Message.Header header(byte[] message, InetAddressAndPort from) throws Exception
    {
        return Message.serializer.extractHeader(ByteBuffer.wrap(message), from, approxTime.now(), VERSION_3014);
    }

    /**
     * The failure response as it goes to a DSE 5.1 node at version 11: {@code INTERNAL_RESPONSE} (verb id 23 in Apache
     * Cassandra 3.x) with the {@code FAIL} param and the optional {@code FAIL_REASON}, no other param, no payload.
     */
    private static void assertFailureResponse(Message<?> response) throws Exception
    {
        assertThat(response.verb()).isEqualTo(Verb.FAILURE_RSP);
        byte[] bytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(response, out, VERSION_3014);
            bytes = out.toByteArray();
        }
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            assertThat(in.readInt()).isEqualTo(0xCA552DFA);
            assertThat((long) in.readInt()).isEqualTo(response.id());
            in.readInt(); // the creation time
            in.skipBytesFully(in.readUnsignedByte()); // the sender
            assertThat(in.readInt()).isEqualTo(Verb.INTERNAL_RSP.id).isEqualTo(23);
            int params = in.readInt();
            Map<String, byte[]> values = new HashMap<>();
            for (int i = 0; i < params; i++)
            {
                String name = in.readUTF();
                byte[] value = new byte[in.readInt()];
                in.readFully(value);
                values.put(name, value);
            }
            assertThat(values.keySet()).containsExactlyInAnyOrder("FAIL", "FAIL_REASON");
            // FAIL is a flag, one byte 0; FAIL_REASON the 2-byte code of the reason, 0 for UNKNOWN
            assertThat(values.get("FAIL")).containsExactly(0);
            assertThat(values.get("FAIL_REASON")).containsExactly(0, 0);
            assertThat(in.readInt()).as("payload size").isZero();
            assertThat(in.available()).isZero();
        }
    }

    /**
     * The size of the payload a pre-4.0 message ends with, read from the header: the magic, the id and the creation
     * time, the sender with its 1-byte length, the verb, the params (each a name with its 2-byte length and a value
     * with its 4-byte length), then the 4-byte payload size.
     */
    private static int payloadSize(byte[] message) throws Exception
    {
        ByteBuffer buf = ByteBuffer.wrap(message);
        assertThat(Message.serializer.inferMessageSize(buf, 0, message.length, VERSION_3014)).isEqualTo(message.length);
        int index = 12;
        index += 1 + (buf.get(index) & 0xFF);
        index += 4;
        int params = buf.getInt(index);
        index += 4;
        for (int i = 0; i < params; i++)
        {
            index += 2 + (buf.getShort(index) & 0xFFFF);
            index += 4 + buf.getInt(index);
        }
        int size = buf.getInt(index);
        assertThat(index + 4 + size).isEqualTo(message.length);
        return size;
    }

    /** Hands {@code frames} to an inbound handler of a large message connection from {@code peer} at version 11. */
    private static void processFrames(InetAddressAndPort peer, FrameDecoder.IntactFrame... frames) throws Exception
    {
        InboundMessageHandlers handlers = MessagingService.instance().getInbound(peer);
        EmbeddedChannel channel = new EmbeddedChannel();
        try
        {
            FrameDecoder decoder = new FrameDecoderLegacy(GlobalBufferPoolAllocator.instance, VERSION_3014);
            InboundMessageHandler handler = handlers.createHandler(decoder, ConnectionType.LARGE_MESSAGES, channel,
                                                                   VERSION_3014);
            for (FrameDecoder.IntactFrame frame : frames)
                assertThat(handler.process(frame)).isTrue();
            assertThat(channel.isOpen()).isTrue();
        }
        finally
        {
            channel.finishAndReleaseAll();
        }
    }

    /** Hands {@code messages} to an inbound handler of a connection from {@code peer} at version 11, in one frame. */
    private static void process(InetAddressAndPort peer, List<byte[]> messages) throws Exception
    {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (byte[] message : messages)
            bytes.write(message);
        InboundMessageHandlers handlers = MessagingService.instance().getInbound(peer);
        EmbeddedChannel channel = new EmbeddedChannel();
        try
        {
            FrameDecoder decoder = new FrameDecoderLegacy(GlobalBufferPoolAllocator.instance, VERSION_3014);
            InboundMessageHandler handler = handlers.createHandler(decoder, ConnectionType.SMALL_MESSAGES, channel,
                                                                   VERSION_3014);
            ShareableBytes frame = ShareableBytes.wrap(ByteBuffer.wrap(bytes.toByteArray()));
            assertThat(handler.process(new FrameDecoder.IntactFrame(true, frame))).isTrue();
            assertThat(channel.isOpen()).isTrue();
        }
        finally
        {
            channel.finishAndReleaseAll();
        }
    }

    private void awaitReceived(int count)
    {
        Util.spinAssertEquals(count, received::size, 10);
    }
}
