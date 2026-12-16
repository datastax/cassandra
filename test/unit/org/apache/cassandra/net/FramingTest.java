/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.net;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.netty.buffer.ByteBuf;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.IVersionedAsymmetricSerializer;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.memory.BufferPools;
import org.apache.cassandra.utils.vint.VIntCoding;

import static java.lang.Math.min;
import static org.apache.cassandra.net.MessagingService.VERSION_30;
import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.net.OutboundConnections.LARGE_MESSAGE_THRESHOLD;
import static org.apache.cassandra.net.ShareableBytes.wrap;

// TODO: test corruption
// TODO: use a different random seed each time
// TODO: use quick theories
public class FramingTest
{
    private static final Logger logger = LoggerFactory.getLogger(FramingTest.class);

    /**
     * The verb of the messages of the pre-4.0 stream tests: the pre-4.0 dialect (DSE 6 compatibility mode) carries only
     * the request verbs of Cassandra 3.0, so one of them gets a byte-array payload for the duration of the class.
     */
    private static final Verb LEGACY_VERB = Verb.ECHO_REQ;
    private static Supplier<? extends IVersionedAsymmetricSerializer<?, ?>> legacyVerbSerializer;

    private static final IVersionedSerializer<byte[]> BYTES_SERIALIZER = new IVersionedSerializer<byte[]>()
    {
        public void serialize(byte[] t, DataOutputPlus out, int version) throws IOException
        {
            out.writeUnsignedVInt32(t.length);
            out.write(t);
        }

        public byte[] deserialize(DataInputPlus in, int version) throws IOException
        {
            byte[] r = new byte[in.readUnsignedVInt32()];
            in.readFully(r);
            return r;
        }

        public long serializedSize(byte[] t, int version)
        {
            return VIntCoding.computeUnsignedVIntSize(t.length) + t.length;
        }
    };

    @BeforeClass
    public static void begin() throws NoSuchFieldException, IllegalAccessException
    {
        DatabaseDescriptor.daemonInitialization();
        legacyVerbSerializer = LEGACY_VERB.unsafeSetSerializer(() -> BYTES_SERIALIZER);
    }

    @AfterClass
    public static void after() throws NoSuchFieldException, IllegalAccessException
    {
        LEGACY_VERB.unsafeSetSerializer(legacyVerbSerializer);
    }

    /** Runs the task in DSE 6 compatibility mode, the only mode in which the pre-4.0 layouts are spoken. */
    private static void inDse6Mode(Runnable task)
    {
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            task.run();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    private static class SequenceOfFrames
    {
        final List<byte[]> original;
        final int[] boundaries;
        final ShareableBytes frames;

        private SequenceOfFrames(List<byte[]> original, int[] boundaries, ByteBuffer frames)
        {
            this.original = original;
            this.boundaries = boundaries;
            this.frames = wrap(frames);
        }
    }

    @Test
    public void testRandomLZ4()
    {
        testSomeFrames(FrameEncoderLZ4.fastInstance, FrameDecoderLZ4.fast(GlobalBufferPoolAllocator.instance));
    }

    @Test
    public void testRandomCrc()
    {
        testSomeFrames(FrameEncoderCrc.instance, FrameDecoderCrc.create(GlobalBufferPoolAllocator.instance));
    }

    private void testSomeFrames(FrameEncoder encoder, FrameDecoder decoder)
    {
        long seed = new SecureRandom().nextLong();
        logger.info("seed: {}, decoder: {}", seed, decoder.getClass().getSimpleName());
        Random random = new Random(seed);
        for (int i = 0 ; i < 1000 ; ++i)
            testRandomSequenceOfFrames(random, encoder, decoder);
    }

    private void testRandomSequenceOfFrames(Random random, FrameEncoder encoder, FrameDecoder decoder)
    {
        SequenceOfFrames sequenceOfFrames = sequenceOfFrames(random, encoder);

        List<byte[]> uncompressed = sequenceOfFrames.original;
        ShareableBytes frames = sequenceOfFrames.frames;
        int[] boundaries = sequenceOfFrames.boundaries;

        int end = frames.get().limit();
        List<FrameDecoder.Frame> out = new ArrayList<>();
        int prevBoundary = -1;
        for (int i = 0 ; i < end ; )
        {
            int limit = i + random.nextInt(1 + end - i);
            decoder.decode(out, frames.slice(i, limit));
            int boundary = Arrays.binarySearch(boundaries, limit);
            if (boundary < 0) boundary = -2 -boundary;

            while (prevBoundary < boundary)
            {
                ++prevBoundary;
                Assert.assertTrue(out.size() >= 1 + prevBoundary);
                verify(uncompressed.get(prevBoundary), ((FrameDecoder.IntactFrame) out.get(prevBoundary)).contents);
            }
            i = limit;
        }
        for (FrameDecoder.Frame frame : out)
            frame.release();
        frames.release();
        Assert.assertNull(decoder.stash);
        Assert.assertTrue(decoder.frames.isEmpty());
    }

    private static void verify(byte[] expect, ShareableBytes actual)
    {
        verify(expect, 0, expect.length, actual);
    }

    private static void verify(byte[] expect, int start, int end, ShareableBytes actual)
    {
        byte[] fetch = new byte[end - start];
        Assert.assertEquals(end - start, actual.remaining());
        actual.get().get(fetch);
        boolean equals = true;
        for (int i = start ; equals && i < end ; ++i)
            equals = expect[i] == fetch[i - start];
        if (!equals)
            Assert.assertArrayEquals(Arrays.copyOfRange(expect, start, end), fetch);
    }

    private static SequenceOfFrames sequenceOfFrames(Random random, FrameEncoder encoder)
    {
        int frameCount = 1 + random.nextInt(8);
        List<byte[]> uncompressed = new ArrayList<>();
        List<ByteBuf> compressed = new ArrayList<>();
        int[] cumulativeCompressedLength = new int[frameCount];
        for (int i = 0 ; i < frameCount ; ++i)
        {
            byte[] bytes = randomishBytes(random, 1, 1 << 15);
            uncompressed.add(bytes);

            FrameEncoder.Payload payload = encoder.allocator().allocate(true, bytes.length);
            payload.buffer.put(bytes);
            payload.finish();

            ByteBuf buffer = encoder.encode(true, payload.buffer);
            compressed.add(buffer);
            cumulativeCompressedLength[i] = (i == 0 ? 0 : cumulativeCompressedLength[i - 1]) + buffer.readableBytes();
        }

        ByteBuffer frames = BufferPools.forNetworking().getAtLeast(cumulativeCompressedLength[frameCount - 1], BufferType.OFF_HEAP);
        for (ByteBuf buffer : compressed)
        {
            frames.put(buffer.internalNioBuffer(buffer.readerIndex(), buffer.readableBytes()));
            buffer.release();
        }
        frames.flip();
        return new SequenceOfFrames(uncompressed, cumulativeCompressedLength, frames);
    }

    @Test
    public void testSerializeSizeMatchesEdgeCases() // See CASSANDRA-16103
    {
        int v40 = MessagingService.Version.VERSION_40.value;
        Consumer<Long> subTest = timeGapInMillis ->
        {
            long createdAt = 0;
            long expiresAt = createdAt + TimeUnit.MILLISECONDS.toNanos(timeGapInMillis);
            Message<NoPayload> message = Message.builder(Verb.READ_REPAIR_RSP, NoPayload.noPayload)
                                                .from(FBUtilities.getBroadcastAddressAndPort())
                                                .withCreatedAt(createdAt)
                                                .withExpiresAt(expiresAt)
                                                .build();

            try (DataOutputBuffer out = new DataOutputBuffer(20))
            {
                Message.serializer.serialize(message, out, v40);
                Assert.assertEquals(message.serializedSize(v40), out.getLength());
            }
            catch (IOException ioe)
            {
                Assert.fail("Unexpected IOEception during test. " + ioe.getMessage());
            }
        };

        // test cases
        subTest.accept(-1L);
        subTest.accept(1L << 7 - 1);
        subTest.accept(1L << 14 - 1);
    }

    /*
     * The unframed pre-4.0 stream (DSE 6 compatibility mode, messaging version 11): a sequence of messages whose
     * boundaries the decoder finds by inferring each message's size from its header. Ported from the 4.0-line tests.
     */

    @Test
    public void burnRandomLegacy()
    {
        inDse6Mode(() -> burnRandomLegacy(200));
    }

    private void burnRandomLegacy(int count)
    {
        int[] versions = new int[] { VERSION_30, VERSION_3014, current_version };
        SecureRandom seed = new SecureRandom();
        Random random = new Random();
        for (int i = 0 ; i < count ; ++i)
        {
            long innerSeed = seed.nextLong();
            float ratio = seed.nextFloat();
            int version = versions[random.nextInt(versions.length)];
            logger.debug("seed: {}, ratio: {}, version: {}", innerSeed, ratio, version);
            random.setSeed(innerSeed);
            testRandomSequenceOfMessages(random, ratio, version, new FrameDecoderLegacy(GlobalBufferPoolAllocator.instance, version));
        }
    }

    @Test
    public void testRandomLegacy()
    {
        inDse6Mode(() -> testRandomLegacy(100));
    }

    private void testRandomLegacy(int count)
    {
        SecureRandom seeds = new SecureRandom();
        for (int messagingVersion : new int[] { VERSION_30, VERSION_3014, current_version })
        {
            FrameDecoder decoder = new FrameDecoderLegacy(GlobalBufferPoolAllocator.instance, messagingVersion);
            testSomeMessages(seeds.nextLong(), count, 0.0f, messagingVersion, decoder);
            testSomeMessages(seeds.nextLong(), count, 0.1f, messagingVersion, decoder);
            testSomeMessages(seeds.nextLong(), count, 0.95f, messagingVersion, decoder);
            testSomeMessages(seeds.nextLong(), count, 1.0f, messagingVersion, decoder);
        }
    }

    private void testSomeMessages(long seed, int count, float largeRatio, int messagingVersion, FrameDecoder decoder)
    {
        logger.info("seed: {}, iterations: {}, largeRatio: {}, messagingVersion: {}, decoder: {}", seed, count, largeRatio, messagingVersion, decoder.getClass().getSimpleName());
        Random random = new Random(seed);
        for (int i = 0 ; i < count ; ++i)
        {
            long innerSeed = random.nextLong();
            logger.debug("inner seed: {}, iteration: {}", innerSeed, i);
            random.setSeed(innerSeed);
            testRandomSequenceOfMessages(random, largeRatio, messagingVersion, decoder);
        }
    }

    private void testRandomSequenceOfMessages(Random random, float largeRatio, int messagingVersion, FrameDecoder decoder)
    {
        SequenceOfFrames sequenceOfMessages = sequenceOfMessages(random, largeRatio, messagingVersion);

        List<byte[]> messages = sequenceOfMessages.original;
        ShareableBytes stream = sequenceOfMessages.frames;

        int end = stream.get().limit();
        List<FrameDecoder.Frame> out = new ArrayList<>();

        int messageStart = 0;
        int messageIndex = 0;
        for (int i = 0 ; i < end ; )
        {
            int limit = i + random.nextInt(1 + end - i);
            decoder.decode(out, stream.slice(i, limit));

            int outIndex = 0;
            byte[] message = messages.get(messageIndex);
            if (i > messageStart)
            {
                int start;
                if (message.length <= LARGE_MESSAGE_THRESHOLD)
                {
                    start = 0;
                }
                else if (!lengthIsReadable(message, limit - messageStart, messagingVersion))
                {
                    // the header is still incomplete, and stashed
                    Assert.assertTrue(out.isEmpty());
                    i = limit;
                    continue;
                }
                else  if (!lengthIsReadable(message, i - messageStart, messagingVersion))
                {
                    // we should have an initial frame containing only some prefix of the message (probably 64 bytes)
                    // that was stashed only to decide how big the message was
                    FrameDecoder.IntactFrame frame = (FrameDecoder.IntactFrame) out.get(outIndex++);
                    Assert.assertFalse(frame.isSelfContained);
                    start = frame.contents.remaining();
                    verify(message, 0, frame.contents.remaining(), frame.contents);
                }
                else
                {
                    start = i - messageStart;
                }

                if (limit >= message.length + messageStart)
                {
                    FrameDecoder.IntactFrame frame = (FrameDecoder.IntactFrame) out.get(outIndex++);
                    Assert.assertEquals(start == 0, frame.isSelfContained);
                    // verify remainder of a large message, or a single fully stashed small message
                    verify(message, start, message.length, frame.contents);

                    messageStart += message.length;
                    if (++messageIndex < messages.size())
                        message = messages.get(messageIndex);
                }
                else if (message.length > LARGE_MESSAGE_THRESHOLD)
                {
                    // verify next portion of a large message; a read that brings none (an empty read, or one ending
                    // with the header) adds no frame
                    if (start < limit - messageStart)
                    {
                        FrameDecoder.IntactFrame frame = (FrameDecoder.IntactFrame) out.get(outIndex++);
                        Assert.assertFalse(frame.isSelfContained);
                        verify(message, start, limit - messageStart, frame.contents);
                    }

                    Assert.assertEquals(outIndex, out.size());
                    for (FrameDecoder.Frame f : out)
                        f.release();
                    out.clear();
                    i = limit;
                    continue;
                }
            }

            // message is fresh
            int beginFrameIndex = messageIndex;
            while (messageStart + message.length <= limit)
            {
                messageStart += message.length;
                if (++messageIndex < messages.size())
                    message = messages.get(messageIndex);
            }

            if (beginFrameIndex < messageIndex)
            {
                FrameDecoder.IntactFrame frame = (FrameDecoder.IntactFrame) out.get(outIndex++);
                Assert.assertTrue(frame.isSelfContained);
                while (beginFrameIndex < messageIndex)
                {
                    byte[] m = messages.get(beginFrameIndex);
                    ShareableBytes bytesToVerify = frame.contents.sliceAndConsume(m.length);
                    verify(m, bytesToVerify);
                    bytesToVerify.release();
                    ++beginFrameIndex;
                }
                Assert.assertFalse(frame.contents.hasRemaining());
            }

            if (limit > messageStart
                && message.length > LARGE_MESSAGE_THRESHOLD
                && lengthIsReadable(message, limit - messageStart, messagingVersion))
            {
                FrameDecoder.IntactFrame frame = (FrameDecoder.IntactFrame) out.get(outIndex++);
                Assert.assertFalse(frame.isSelfContained);
                verify(message, 0, limit - messageStart, frame.contents);
            }

            Assert.assertEquals(outIndex, out.size());
            for (FrameDecoder.Frame frame : out)
                frame.release();
            out.clear();

            i = limit;
        }
        stream.release();
        Assert.assertTrue(stream.isReleased());
        Assert.assertNull(decoder.stash);
        Assert.assertTrue(decoder.frames.isEmpty());
    }

    private static boolean lengthIsReadable(byte[] message, int limit, int messagingVersion)
    {
        try
        {
            return Message.serializer.inferMessageSize(ByteBuffer.wrap(message), 0, limit, messagingVersion) >= 0;
        }
        catch (Message.InvalidLegacyProtocolMagic e)
        {
            throw new IllegalStateException(e);
        }
    }

    private static SequenceOfFrames sequenceOfMessages(Random random, float largeRatio, int messagingVersion)
    {
        int messageCount = 1 + random.nextInt(63);
        List<byte[]> messages = new ArrayList<>();
        int[] cumulativeLength = new int[messageCount];
        for (int i = 0 ; i < messageCount ; ++i)
        {
            byte[] payload;
            if (random.nextFloat() < largeRatio) payload = randomishBytes(random, 1 << 16, 1 << 17);
            else payload = randomishBytes(random, 1, 1 << 16);
            Message<byte[]> messageObj = Message.out(LEGACY_VERB, payload);

            byte[] message;
            try (DataOutputBuffer out = new DataOutputBuffer(messageObj.serializedSize(messagingVersion)))
            {
                Message.serializer.serialize(messageObj, out, messagingVersion);
                message = out.toByteArray();
            }
            catch (IOException e)
            {
                throw new IllegalStateException(e);
            }
            messages.add(message);

            cumulativeLength[i] = (i == 0 ? 0 : cumulativeLength[i - 1]) + message.length;
        }

        ByteBuffer frames = BufferPools.forNetworking().getAtLeast(cumulativeLength[messageCount - 1], BufferType.OFF_HEAP);
        for (byte[] buffer : messages)
            frames.put(buffer);
        frames.flip();
        return new SequenceOfFrames(messages, cumulativeLength, frames);
    }

    /**
     * A pre-4.0 stream with a malformed header: an address that is neither IPv4 nor IPv6, a negative param count, a
     * payload longer than the maximum message size. The decoder refuses each as soon as it reads the length, before
     * buffering the rest; the exception ends the connection through the handler's exception path, and discarding the
     * decoder, as closing the channel does, releases the part of the message it had stashed.
     */
    @Test
    public void malformedLegacyStreamsAreRefused()
    {
        inDse6Mode(() -> {
            // magic, id, creation time; the address size and address; the verb; the param count; the payload size
            assertRefused(Message.InvalidPre40MessageException.class, legacyHeader(7, 0, 0));
            assertRefused(Message.InvalidPre40MessageException.class, legacyHeader(4, -1, 0));
            assertRefused(Message.InvalidPre40MessageException.class, legacyHeader(4, 0, -1));
            assertRefused(Message.OversizedMessageException.class, legacyHeader(4, 0, Integer.MAX_VALUE));
        });
    }

    /**
     * A large pre-4.0 message whose header arrives in two reads, the second ending exactly at the end of the header,
     * followed by its body and a small message: the large message reads back whole from its frames, and the small
     * message follows in a contained frame.
     */
    @Test
    public void testLegacyLargeMessageHeaderSplitAtPayload()
    {
        inDse6Mode(() -> {
            Random random = new Random(0);
            byte[] payload = randomishBytes(random, LARGE_MESSAGE_THRESHOLD + 1, LARGE_MESSAGE_THRESHOLD + 1024);
            byte[] large = serializeLegacy(payload);
            byte[] small = serializeLegacy(randomishBytes(random, 1, 64));
            int headerEnd = 0;
            while (!lengthIsReadable(large, headerEnd, VERSION_3014))
                ++headerEnd;
            byte[] stream = new byte[large.length + small.length];
            System.arraycopy(large, 0, stream, 0, large.length);
            System.arraycopy(small, 0, stream, large.length, small.length);

            FrameDecoderLegacy decoder = new FrameDecoderLegacy(GlobalBufferPoolAllocator.instance, VERSION_3014);
            List<FrameDecoder.Frame> out = new ArrayList<>();
            decoder.decode(out, legacyBytes(stream, 0, 6));
            decoder.decode(out, legacyBytes(stream, 6, headerEnd));
            decoder.decode(out, legacyBytes(stream, headerEnd, stream.length));

            List<ShareableBytes> largeFrames = new ArrayList<>();
            FrameDecoder.IntactFrame contained = null;
            for (FrameDecoder.Frame frame : out)
            {
                FrameDecoder.IntactFrame intact = (FrameDecoder.IntactFrame) frame;
                if (intact.isSelfContained)
                    contained = intact;
                else
                    largeFrames.add(intact.contents);
            }

            try (ChunkedInputPlus input = ChunkedInputPlus.of(largeFrames))
            {
                Message<byte[]> message =
                    Message.serializer.deserialize(input, FBUtilities.getBroadcastAddressAndPort(), VERSION_3014);
                Assert.assertArrayEquals(payload, message.payload);
                Assert.assertEquals(0, input.remainder());
            }
            catch (IOException e)
            {
                throw new AssertionError(e);
            }
            Assert.assertNotNull(contained);
            verify(small, contained.contents);
            contained.release();
            Assert.assertNull(decoder.stash);
        });
    }

    /**
     * A small, a large and a small pre-4.0 message read in three parts, with an empty read after the first and the
     * second part: split at every pair of points from the start of the stream to past the stash of the large message's
     * header, at every pair around the end of its body, and at every point of the first range with a point just around
     * the end of the body. No frame is empty, and each message reads back whole from its frames.
     */
    @Test
    public void testLegacyLargeMessageSplitAtEveryBoundary()
    {
        inDse6Mode(() -> {
            Random random = new Random(1);
            byte[][] payloads = { randomishBytes(random, 1, 64),
                                  randomishBytes(random, LARGE_MESSAGE_THRESHOLD + 1, LARGE_MESSAGE_THRESHOLD + 1024),
                                  randomishBytes(random, 1, 64) };
            byte[][] messages = new byte[payloads.length][];
            int length = 0;
            for (int i = 0; i < payloads.length; i++)
            {
                messages[i] = serializeLegacy(payloads[i]);
                length += messages[i].length;
            }
            byte[] stream = new byte[length];
            for (int i = 0, offset = 0; i < messages.length; offset += messages[i].length, i++)
                System.arraycopy(messages[i], 0, stream, offset, messages[i].length);

            int largeStart = messages[0].length;
            int largeEnd = largeStart + messages[1].length;
            int headerEnd = 0;
            while (!lengthIsReadable(messages[1], headerEnd, VERSION_3014))
                ++headerEnd;
            // the decoder stashes at least 64 bytes of a header it cannot read yet
            int stashEnd = largeStart + Math.max(64, headerEnd);
            ShareableBytes bytes = legacyBytes(stream, 0, stream.length);
            for (int first = 0; first <= stashEnd + 2; first++)
            {
                for (int second = first; second <= stashEnd + 2; second++)
                    assertSplitDecodes(bytes, first, second, messages, payloads);
                for (int second = largeEnd - 2; second <= largeEnd + 2; second++)
                    assertSplitDecodes(bytes, first, second, messages, payloads);
                assertSplitDecodes(bytes, first, stream.length, messages, payloads);
            }
            for (int first = largeEnd - 66; first <= stream.length; first++)
                for (int second = first; second <= stream.length; second++)
                    assertSplitDecodes(bytes, first, second, messages, payloads);
            bytes.release();
            Assert.assertTrue(bytes.isReleased());
        });
    }

    /** Decodes the stream in reads split at the two points, with an empty read after each, and checks the frames. */
    private static void assertSplitDecodes(ShareableBytes bytes, int first, int second, byte[][] messages,
                                           byte[][] payloads)
    {
        int end = bytes.get().limit();
        FrameDecoderLegacy decoder = new FrameDecoderLegacy(GlobalBufferPoolAllocator.instance, VERSION_3014);
        List<FrameDecoder.Frame> out = new ArrayList<>();
        decoder.decode(out, bytes.slice(0, first));
        decoder.decode(out, bytes.slice(first, first));
        decoder.decode(out, bytes.slice(first, second));
        decoder.decode(out, bytes.slice(second, second));
        decoder.decode(out, bytes.slice(second, end));
        try
        {
            assertFramesCarry(out, messages, payloads);
            Assert.assertNull(decoder.stash);
        }
        catch (Throwable t)
        {
            throw new AssertionError("reads split at " + first + " and " + second, t);
        }
    }

    /**
     * The frames of a pre-4.0 stream carry its messages in order: none is empty, a self-contained frame holds whole
     * messages, and the frames of a large message read back as {@link InboundMessageHandler} reads them. Releases them.
     */
    private static void assertFramesCarry(List<FrameDecoder.Frame> frames, byte[][] messages, byte[][] payloads)
    throws IOException
    {
        int next = 0;
        List<ShareableBytes> large = new ArrayList<>();
        int largeLength = 0;
        for (FrameDecoder.Frame frame : frames)
        {
            FrameDecoder.IntactFrame intact = (FrameDecoder.IntactFrame) frame;
            Assert.assertTrue("an empty frame", intact.contents.hasRemaining());
            if (intact.isSelfContained)
            {
                Assert.assertTrue("a self-contained frame inside a large message", large.isEmpty());
                while (intact.contents.hasRemaining())
                {
                    ShareableBytes message = intact.contents.sliceAndConsume(messages[next].length);
                    verify(messages[next++], message);
                    message.release();
                }
                intact.release();
                continue;
            }

            Assert.assertTrue(messages[next].length > LARGE_MESSAGE_THRESHOLD);
            large.add(intact.contents);
            largeLength += intact.contents.remaining();
            Assert.assertTrue("a frame past the end of a large message", largeLength <= messages[next].length);
            if (largeLength < messages[next].length)
                continue;

            try (ChunkedInputPlus input = ChunkedInputPlus.of(large))
            {
                Message<byte[]> message =
                    Message.serializer.deserialize(input, FBUtilities.getBroadcastAddressAndPort(), VERSION_3014);
                Assert.assertArrayEquals(payloads[next++], message.payload);
                Assert.assertEquals(0, input.remainder());
            }
            large = new ArrayList<>();
            largeLength = 0;
        }
        Assert.assertTrue("a large message not read whole", large.isEmpty());
        Assert.assertEquals(messages.length, next);
    }

    private static byte[] serializeLegacy(byte[] payload)
    {
        Message<byte[]> message = Message.out(LEGACY_VERB, payload);
        try (DataOutputBuffer out = new DataOutputBuffer(message.serializedSize(VERSION_3014)))
        {
            Message.serializer.serialize(message, out, VERSION_3014);
            return out.toByteArray();
        }
        catch (IOException e)
        {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] legacyHeader(int addressSize, int paramCount, int payloadSize)
    {
        ByteBuffer header = ByteBuffer.allocate(12 + 1 + addressSize + 12);
        header.putInt(Message.PROTOCOL_MAGIC).putInt(1).putInt(0);
        header.put((byte) addressSize).put(new byte[addressSize]);
        header.putInt(LEGACY_VERB.toPre40Verb().id).putInt(paramCount).putInt(payloadSize);
        return header.array();
    }

    private static void assertRefused(Class<? extends RuntimeException> refusal, byte[] header)
    {
        FrameDecoderLegacy decoder = new FrameDecoderLegacy(GlobalBufferPoolAllocator.instance, VERSION_3014);
        List<FrameDecoder.Frame> out = new ArrayList<>();
        // the first bytes alone are stashed, as a read that ends early in the header leaves them
        decoder.decode(out, legacyBytes(header, 0, 6));
        Assert.assertNotNull(decoder.stash);
        Assert.assertThrows(refusal, () -> decoder.decode(out, legacyBytes(header, 6, header.length)));
        Assert.assertTrue(out.isEmpty());
        decoder.discard();
        Assert.assertNull(decoder.stash);
    }

    private static ShareableBytes legacyBytes(byte[] bytes, int from, int to)
    {
        ByteBuffer buffer = BufferPools.forNetworking().getAtLeast(to - from, BufferType.OFF_HEAP);
        buffer.put(bytes, from, to - from);
        buffer.flip();
        return wrap(buffer);
    }

    public static byte[] randomishBytes(Random random, int minLength, int maxLength)
    {
        byte[] bytes = new byte[minLength + random.nextInt(Math.max(1, maxLength - minLength))];
        int runLength = 1 + random.nextInt(255);
        for (int i = 0 ; i < bytes.length ; i += runLength)
        {
            byte b = (byte) random.nextInt(256);
            Arrays.fill(bytes, i, min(bytes.length, i + runLength), b);
        }
        return bytes;
    }

}
