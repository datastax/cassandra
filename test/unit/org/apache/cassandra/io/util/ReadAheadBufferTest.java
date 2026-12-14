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

package org.apache.cassandra.io.util;


import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;
import org.quicktheories.WithQuickTheories;
import org.quicktheories.core.Gen;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.compress.CorruptBlockException;
import org.apache.cassandra.io.sstable.CorruptSSTableException;

import static java.lang.Math.max;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ReadAheadBufferTest implements WithQuickTheories
{
    private static final Logger logger = LoggerFactory.getLogger(ReadAheadBufferTest.class);

    private static final int BUFFER_SIZE = new DataStorageSpec.IntKibibytesBound("256KiB").toBytes(); 
    private static final int NUM_FILES = 5;
    protected static final File[] files = new File[NUM_FILES];
    protected static Integer seed;

    @BeforeClass
    public static void setup()
    {
        seed = new Random().nextInt();
        logger.info("Seed: {}", seed);

        Random seeded = new Random(seed);
        for (int i = 0; i < NUM_FILES; i++)
        {
            int size = seeded.nextInt((Integer.MAX_VALUE - 1) / 8);
            files[i] = writeFile(seed, size);
        }
    }

    @Test
    public void testLastBlockReads()
    {
        qt().withFixedSeed(seed).forAll(lastBlockReads()).checkAssert(this::testReads);
    }

    @Test
    public void testReadsLikeChannelProxy()
    {
        qt().withFixedSeed(seed).forAll(reads()).checkAssert(this::testReads);
    }

    @Test
    public void allocateInitialisesBufferSizeFromCapacity()
    {
        try (ChannelProxy channel = new ChannelProxy(files[0]))
        {
            try (ReadAheadBuffer buffer = new ReadAheadBuffer(channel, BUFFER_SIZE, BufferType.OFF_HEAP))
            {
                assertFalse(buffer.hasBuffer());

                buffer.allocateBuffer();

                // Allocation must record the actual buffer size, not leave it unset.
                assertTrue(buffer.hasBuffer());
                assertEquals("allocate must initialise bufferSize from capacity", BUFFER_SIZE, buffer.bufferSize());
            }
        }
    }

    @Test
    public void independentInstancesDoNotShareBuffer() throws CorruptBlockException
    {
        
        File file = files[0];
        try (ChannelProxy channel = new ChannelProxy(file))
        {
            try (ReadAheadBuffer a = new ReadAheadBuffer(channel, BUFFER_SIZE, BufferType.OFF_HEAP); ReadAheadBuffer b = new ReadAheadBuffer(channel, BUFFER_SIZE, BufferType.OFF_HEAP))
            {
                a.fill(0);

                // Advance b to a different block if the file is large enough; else keep it on block 0.
                long secondBlock = BUFFER_SIZE;
                b.fill(channel.size() > secondBlock ? secondBlock : 0);

                // a must still read block 0. A shared buffer would return b's block here.
                int readSize = Math.min(100, (int) channel.size());
                ByteBuffer expected = ByteBuffer.allocate(readSize);
                assertEquals(readSize, channel.read(expected, 0));
                expected.flip();

                ByteBuffer actual = ByteBuffer.allocate(readSize);
                a.read(actual, readSize);
                actual.flip();

                assertEquals(expected, actual);
            }
        }
    }

    @Test
    public void failedLoadInvalidatesBufferedBlock() throws Exception
    {
        File file = FileUtils.createDeletableTempFile("read_ahead_failed_load", ".bin");
        byte[] data = new byte[BUFFER_SIZE * 2];
        new Random(seed).nextBytes(data);
        Files.write(file.toPath(), data);

        try (ChannelProxy channel = new ChannelProxy(file);
             ReadAheadBuffer buffer = new ReadAheadBuffer(channel, BUFFER_SIZE, BufferType.OFF_HEAP))
        {
            buffer.fill(0);

            // The buffer sized itself for the original file, so after truncating, loading the second block comes up short.
            try (FileChannel fileChannel = FileChannel.open(file.toPath(), StandardOpenOption.WRITE))
            {
                fileChannel.truncate(BUFFER_SIZE + BUFFER_SIZE / 2);
            }
            // The failed load has overwritten part of the buffer, which held block 0.
            assertThatThrownBy(() -> buffer.fill(BUFFER_SIZE)).isInstanceOf(CorruptBlockException.class);

            // Block 0 must be loaded again rather than served from the partly overwritten buffer.
            buffer.fill(0);
            ByteBuffer actual = ByteBuffer.allocate(100);
            buffer.read(actual, 100);
            actual.flip();
            assertEquals(ByteBuffer.wrap(data, 0, 100), actual);
        }
    }

    @Test
    public void closeFreesBufferAndIsIdempotent()
    {
        try (ChannelProxy channel = new ChannelProxy(files[0]))
        {
            ReadAheadBuffer buffer = new ReadAheadBuffer(channel, BUFFER_SIZE, BufferType.OFF_HEAP);
            buffer.allocateBuffer();
            assertTrue(buffer.hasBuffer());

            buffer.close();
            assertFalse("close must free the owned buffer", buffer.hasBuffer());

            // A second close must not double-free.
            buffer.close();
            assertFalse(buffer.hasBuffer());
        }
    }

    @Test
    public void fillAfterCloseFails()
    {
        try (ChannelProxy channel = new ChannelProxy(files[0]))
        {
            ReadAheadBuffer buffer = new ReadAheadBuffer(channel, BUFFER_SIZE, BufferType.OFF_HEAP);
            buffer.close();

            assertThatThrownBy(() -> buffer.fill(0)).isInstanceOf(IllegalStateException.class)
                                                    .hasMessageContaining("has been released");
            assertThatThrownBy(buffer::allocateBuffer).isInstanceOf(IllegalStateException.class)
                                                      .hasMessageContaining("has been released");
            assertFalse(buffer.hasBuffer());
        }
    }

    @Test
    public void accessBeforeAllocationFails()
    {
        try (ChannelProxy channel = new ChannelProxy(files[0]);
             ReadAheadBuffer buffer = new ReadAheadBuffer(channel, BUFFER_SIZE, BufferType.OFF_HEAP))
        {
            assertThatThrownBy(buffer::remaining).isInstanceOf(IllegalStateException.class)
                                                 .hasMessageContaining("is not allocated");
            assertThatThrownBy(() -> buffer.read(ByteBuffer.allocate(1), 1)).isInstanceOf(IllegalStateException.class)
                                                                            .hasMessageContaining("is not allocated");
        }
    }

    protected void testReads(InputData propertyInputs)
    {
        try (ChannelProxy channel = new ChannelProxy(propertyInputs.file);
             ReadAheadBuffer rab = new ReadAheadBuffer(channel, BUFFER_SIZE, BufferType.OFF_HEAP) )
        {
            for (Read read : propertyInputs.reads)
            {
                testRead(read.position, read.length, channel, rab);
            }
        }
    }

    protected static void testRead(long position, int length, ChannelProxy bufferedChannel, ReadAheadBuffer rab)
    {
        int readSize = Math.min(length, (int) (bufferedChannel.size() - position));
        ByteBuffer buf1 = ByteBuffer.allocate(readSize);
        assertEquals(readSize, bufferedChannel.read(buf1, position));
        buf1.flip();

        ByteBuffer buf2 = ByteBuffer.allocate(readSize);
        try
        {
            int copied = 0;
            while (copied < readSize)
            {
                rab.fill(position + copied);
                int leftToRead = readSize - copied;
                if (rab.remaining() >= leftToRead)
                    copied += rab.read(buf2, leftToRead);
                else
                    copied += rab.read(buf2, rab.remaining());
            }
        }
        catch (CorruptSSTableException | CorruptBlockException e)
        {
            throw new RuntimeException(e);
        }

        buf2.flip();
        assertEquals(buf1, buf2);
    }

    protected Gen<InputData> reads()
    {
        return arbitrary().pick(List.of(files))
                          .flatMap(file ->
                                   lists().of(longs().between(0, fileSize(file)).zip(integers().between(1, 100), Read::new))
                                          .ofSizeBetween(5, 10)
                                          .map(reads -> new InputData(file, reads)));
    }

    protected Gen<InputData> lastBlockReads()
    {
        return arbitrary().pick(List.of(files))
                          .flatMap(file ->
                                   lists().of(longs().between(max(0, fileSize(file) - BUFFER_SIZE), fileSize(file)).zip(integers().between(1, 100), Read::new))
                                          .ofSizeBetween(5, 10)
                                          .map(reads -> new InputData(file, reads)));
    }

    private long fileSize(File file)
    {
        try
        {
            return Files.size(file.toPath());
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static class Read
    {
        private final long position;
        private final int length;

        private Read(long position, int length)
        {
            this.position = position;
            this.length = length;
        }
    }

    protected static class InputData
    {

        protected final File file;
        protected final List<Read> reads;

        public InputData(File file, List<Read> reads)
        {
            this.file = file;
            this.reads = reads;
        }
    }

    private static File writeFile(int seed, int length)
    {
        byte[] dataChunk = new byte[4096 * 8];
        java.util.Random random = new Random(seed);
        int writtenData = 0;

        File file = FileUtils.createDeletableTempFile("read_ahead_data", ".bin");
        try (FileOutputStream fos = new FileOutputStream(file.toJavaIOFile()))
        {
            while (writtenData < length)
            {
                random.nextBytes(dataChunk);
                int toWrite = Math.min((length - writtenData), dataChunk.length);
                fos.write(dataChunk, 0, toWrite);
                writtenData += toWrite;
            }
            fos.flush();
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }

        return file;
    }
}
