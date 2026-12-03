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

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.util.concurrent.FastThreadLocal;
import io.netty.util.concurrent.FastThreadLocalThread;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.io.compress.CompressedSequentialWriter;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.ObjectSizes;

import static org.junit.Assert.assertTrue;

/**
 * {@link ThreadLocalReadAheadBuffer} keeps one static per-thread map keyed by file path. Entries are created by every
 * compressed chunk read (not only scans), because {@code CompressedChunkReader.Standard.readChunk} calls
 * {@code scanReader.allocated()}, which calls {@code computeIfAbsent}. An entry is removed only by {@code close()}
 * on the thread that closes the file, so every other thread that read the file keeps its entry. Since sstable paths
 * are never reused, those entries build up for the lifetime of the thread.
 * <p>
 * These tests read files on a long-lived "request" thread, close them on another thread (as happens when an sstable
 * is released), and check that the request thread's map has no entries left for the closed files. On failure they
 * report the heap those entries hold, and any read-ahead buffer still attached to them.
 */
public class ThreadLocalReadAheadBufferLeakTest
{
    private static final int NUM_FILES = 20;
    private static final int CHUNK_LENGTH = CompressionParams.DEFAULT_CHUNK_LENGTH;

    private final List<File> files = new ArrayList<>();
    private ExecutorService requestThread;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setup() throws IOException
    {
        // the scan reader, and with it the read-ahead buffer, only exists if the buffer is larger than a chunk
        assertTrue(DatabaseDescriptor.getCompressedReadAheadBufferSize() > CHUNK_LENGTH);

        for (int i = 0; i < NUM_FILES; i++)
            files.add(writeCompressedFile());

        // a single long-lived FastThreadLocalThread, like a SEP worker
        requestThread = Executors.newSingleThreadExecutor(r -> new FastThreadLocalThread(r, "request-thread"));
    }

    @After
    public void cleanup() throws InterruptedException
    {
        requestThread.shutdownNow();
        requestThread.awaitTermination(10, TimeUnit.SECONDS);
        for (File f : files)
        {
            FileUtils.deleteWithConfirm(f);
            FileUtils.deleteWithConfirm(metadataFile(f));
        }
    }

    @Test
    public void testRandomAccessReadsLeaveNoEntriesAfterCloseOnAnotherThread() throws Exception
    {
        testNoEntriesLeft(false);
    }

    @Test
    public void testScansLeaveNoEntriesAfterCloseOnAnotherThread() throws Exception
    {
        testNoEntriesLeft(true);
    }

    private void testNoEntriesLeft(boolean forScan) throws Exception
    {
        List<CompressionMetadata> metadatas = new ArrayList<>();
        List<FileHandle> handles = new ArrayList<>();
        Set<String> paths = new HashSet<>();
        for (File f : files)
        {
            CompressionMetadata metadata = CompressionMetadata.open(metadataFile(f), f.length(), true);
            metadatas.add(metadata);
            handles.add(new FileHandle.Builder(f).withCompressionMetadata(metadata).complete());
            paths.add(f.path());
        }

        // read every file on the request thread, closing each reader normally
        requestThread.submit(() -> {
            for (FileHandle handle : handles)
            {
                try (RandomAccessReader reader = forScan ? handle.createReaderForScan() : handle.createReader())
                {
                    reader.readFully(new byte[CHUNK_LENGTH * 2]);
                }
            }
            return null;
        }).get();

        // release the files on this thread, like an sstable released by compaction or a reference drop elsewhere
        for (FileHandle handle : handles)
            handle.close();
        for (CompressionMetadata metadata : metadatas)
            metadata.close();

        // the request thread's entries for the closed files, and what they hold; measured on that thread because the
        // map is per thread
        LeftOver leftOver = requestThread.submit(() -> {
            LeftOver result = new LeftOver();
            for (Map.Entry<String, ?> entry : blockMapOfCurrentThread().entrySet())
                if (paths.contains(entry.getKey()))
                    result.add(entry);
            return result;
        }).get();

        assertTrue(String.format("request thread still holds read-ahead entries for %d of %d closed files (forScan=%b), " +
                                 "holding %s (%d bytes) of untracked heap, about %d bytes per entry; " +
                                 "%d of them still hold a read-ahead buffer (%s of buffer data)",
                                 leftOver.entries, paths.size(), forScan,
                                 FBUtilities.prettyPrintMemory(leftOver.heapBytes), leftOver.heapBytes,
                                 leftOver.entries == 0 ? 0 : leftOver.heapBytes / leftOver.entries,
                                 leftOver.buffers, FBUtilities.prettyPrintMemory(leftOver.bufferBytes)),
                   leftOver.entries == 0);
    }

    /**
     * Entries left in a thread's read-ahead map, and the memory they keep alive: the map node, the path string (which
     * outlives the sstable), the {@code Block}, and the buffer if one is still attached.
     */
    private static class LeftOver
    {
        int entries;
        long heapBytes;
        int buffers;
        long bufferBytes;

        void add(Map.Entry<String, ?> entry) throws ReflectiveOperationException
        {
            entries++;
            heapBytes += ObjectSizes.measure(entry) + ObjectSizes.sizeOf(entry.getKey()) + ObjectSizes.measure(entry.getValue());

            ByteBuffer buffer = bufferOf(entry.getValue());
            if (buffer != null)
            {
                buffers++;
                // counted apart from the heap total, as the data may be on or off heap depending on the compressor
                heapBytes += ObjectSizes.sizeOnHeapExcludingDataOf(buffer);
                bufferBytes += buffer.capacity();
            }
        }
    }

    private static ByteBuffer bufferOf(Object block) throws ReflectiveOperationException
    {
        Field field = block.getClass().getDeclaredField("buffer");
        field.setAccessible(true);
        return (ByteBuffer) field.get(block);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, ?> blockMapOfCurrentThread() throws ReflectiveOperationException
    {
        Field field = ThreadLocalReadAheadBuffer.class.getDeclaredField("blockMap");
        field.setAccessible(true);
        return ((FastThreadLocal<Map<String, ?>>) field.get(null)).get();
    }

    private static File metadataFile(File f)
    {
        return new File(f.path() + ".metadata");
    }

    private static File writeCompressedFile() throws IOException
    {
        File f = FileUtils.createTempFile("readahead-leak", ".db");
        MetadataCollector collector = new MetadataCollector(new ClusteringComparator(BytesType.instance));
        try (CompressedSequentialWriter writer = new CompressedSequentialWriter(f, metadataFile(f), null, ChecksumType.CRC32,
                                                                              SequentialWriterOption.DEFAULT,
                                                                              CompressionParams.lz4(CHUNK_LENGTH),
                                                                              collector))
        {
            // compressible data, so chunks take the decompression path in readChunk
            byte[] row = "abcdefghijklmnopqrstuvwxyz0123456789".getBytes();
            for (int i = 0; i < (CHUNK_LENGTH * 8) / row.length; i++)
                writer.write(row);
            writer.finish();
        }
        return f;
    }
}
