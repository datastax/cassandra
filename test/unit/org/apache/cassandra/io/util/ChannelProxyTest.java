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

package org.apache.cassandra.io.util;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.FSReadError;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ChannelProxyTest
{
    private static final int MAX_BYTES_PER_READ = 3;

    @BeforeClass
    public static void setupDD()
    {
        // ChannelProxy hands failures to JVMStabilityInspector, which needs the disk failure policy
        DatabaseDescriptor.daemonInitialization();
    }

    /**
     * A channel holding the given content that returns at most {@link #MAX_BYTES_PER_READ} bytes per read, which the
     * {@link FileChannel} contract allows, and -1 only at the end of the content.
     */
    private static ChannelProxy channelReturningShortReads(byte[] content) throws IOException
    {
        FileChannel channel = mock(FileChannel.class);
        when(channel.read(any(ByteBuffer.class), anyLong())).thenAnswer(invocation -> {
            ByteBuffer dst = invocation.getArgument(0);
            long position = invocation.getArgument(1);
            if (position >= content.length)
                return -1;
            int count = (int) Math.min(Math.min(dst.remaining(), MAX_BYTES_PER_READ), content.length - position);
            dst.put(content, (int) position, count);
            return count;
        });
        return new ChannelProxy(new File("short-reads.db"), channel);
    }

    private static byte[] content()
    {
        byte[] content = new byte[20];
        for (int i = 0; i < 20; i++)
            content[i] = (byte) i;
        return content;
    }

    @Test
    public void readFillsTheBufferDespiteShortReads() throws IOException
    {
        byte[] content = content();
        try (ChannelProxy proxy = channelReturningShortReads(content))
        {
            ByteBuffer buffer = ByteBuffer.allocate(10);
            assertEquals(10, proxy.read(buffer, 5));
            buffer.flip();
            assertEquals(ByteBuffer.wrap(content, 5, 10), buffer);
        }
    }

    @Test
    public void readReturnsTheBytesAvailableWhenTheFileEndsFirst() throws IOException
    {
        byte[] content = content();
        try (ChannelProxy proxy = channelReturningShortReads(content))
        {
            ByteBuffer buffer = ByteBuffer.allocate(10);
            assertEquals(4, proxy.read(buffer, 16));
            buffer.flip();
            assertEquals(ByteBuffer.wrap(content, 16, 4), buffer);
        }
    }

    @Test
    public void readReturnsMinusOneAtTheEndOfTheFile() throws IOException
    {
        try (ChannelProxy proxy = channelReturningShortReads(content()))
        {
            assertEquals(-1, proxy.read(ByteBuffer.allocate(10), 20));
        }
    }

    @Test
    public void readKeepsReadingWhenTheChannelReturnsZeroBytes() throws IOException
    {
        // FileChannel can report zero bytes without being at the end of the file (a non-blocking channel with nothing
        // available yet), so zero must not end the read.
        byte[] content = content();
        FileChannel channel = mock(FileChannel.class);
        AtomicInteger calls = new AtomicInteger();
        when(channel.read(any(ByteBuffer.class), anyLong())).thenAnswer(invocation -> {
            ByteBuffer dst = invocation.getArgument(0);
            long position = invocation.getArgument(1);
            // every other call makes no progress
            if (calls.getAndIncrement() % 2 == 0)
                return 0;
            int count = (int) Math.min(Math.min(dst.remaining(), MAX_BYTES_PER_READ), content.length - position);
            dst.put(content, (int) position, count);
            return count;
        });
        try (ChannelProxy proxy = new ChannelProxy(new File("zero-reads.db"), channel))
        {
            ByteBuffer buffer = ByteBuffer.allocate(10);
            assertEquals(10, proxy.read(buffer, 5));
            buffer.flip();
            assertEquals(ByteBuffer.wrap(content, 5, 10), buffer);
        }
    }

    @Test(expected = FSReadError.class)
    public void readWithNegativePositionFails() throws IOException
    {
        FileChannel channel = mock(FileChannel.class);
        when(channel.read(any(ByteBuffer.class), anyLong())).thenThrow(new IllegalArgumentException("negative position"));
        try (ChannelProxy proxy = new ChannelProxy(new File("negative.db"), channel))
        {
            proxy.read(ByteBuffer.allocate(10), -1);
        }
    }

    @Test
    public void readIntoAFullBufferReturnsZero() throws IOException
    {
        try (ChannelProxy proxy = channelReturningShortReads(content()))
        {
            ByteBuffer buffer = ByteBuffer.allocate(0);
            assertEquals(0, proxy.read(buffer, 0));
        }
    }
}
