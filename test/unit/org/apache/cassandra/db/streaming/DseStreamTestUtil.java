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

package org.apache.cassandra.db.streaming;

import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.List;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufOutputStream;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.FileRegion;
import io.netty.channel.embedded.EmbeddedChannel;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.AsyncStreamingOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamReaderTest;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.StreamSummary;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.assertj.core.api.Assertions.assertThat;

/** Streams of a local sstable to this node, and the sstable helpers of the tests of the DSE storage modes. */
public final class DseStreamTestUtil
{
    private DseStreamTestUtil()
    {
    }

    /**
     * Streams every partition of {@code source} to this node, sent as by a node outside the DSE modes: as a stream of
     * the whole sstable if {@code entire}, otherwise of a part of it; receives it in the mode the test set.
     */
    public static void streamToThisNode(ColumnFamilyStore cfs, SSTableReader source, boolean entire) throws Throwable
    {
        ByteBuf serialized = Unpooled.buffer();
        try
        {
            StreamSession session = StreamReaderTest.setupStreamingSessionForTest();
            session.prepareReceiving(new StreamSummary(cfs.metadata.id, 1, source.bytesOnDisk()));
            StorageCompatibilityMode receiverMode = DatabaseDescriptor.getStorageCompatibilityMode();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            try
            {
                send(session, source, serialized);
            }
            finally
            {
                DatabaseDescriptor.setStorageCompatibilityMode(receiverMode);
            }
            receive(cfs, session, serialized, entire);
        }
        finally
        {
            serialized.release();
        }
    }

    /** Writes the stream of every partition of {@code source} into {@code serialized}. */
    private static void send(StreamSession session, SSTableReader source, ByteBuf serialized) throws Throwable
    {
        Token min = source.getPartitioner().getMinimumToken();
        List<Range<Token>> ranges = Range.normalize(List.of(new Range<>(min, min)));
        EmbeddedChannel channel = new EmbeddedChannel(new ChannelOutboundHandlerAdapter()
        {
            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception
            {
                if (msg instanceof FileRegion)
                {
                    // the components of a whole sstable, sent zero-copy
                    FileRegion region = (FileRegion) msg;
                    WritableByteChannel target = Channels.newChannel(new ByteBufOutputStream(serialized));
                    for (long sent = 0; sent < region.count(); )
                        sent += region.transferTo(target, sent);
                }
                else
                {
                    ByteBuf buf = (ByteBuf) msg;
                    serialized.writeBytes(buf, buf.readerIndex(), buf.readableBytes());
                }
                super.write(ctx, msg, promise);
            }
        });
        Ref<SSTableReader> ref = source.ref();
        try (AsyncStreamingOutputPlus out = new AsyncStreamingOutputPlus(channel))
        {
            CassandraOutgoingFile outgoing = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, ref,
                                                                       source.getPositionsForRanges(ranges), ranges,
                                                                       source.estimatedKeys());
            outgoing.write(session, out, MessagingService.current_version);
        }
        finally
        {
            ref.release();
            channel.finishAndReleaseAll();
        }
    }

    /** Receives the stream in {@code serialized}, of the whole sstable if {@code entire}. */
    private static void receive(ColumnFamilyStore cfs, StreamSession session, ByteBuf serialized, boolean entire)
    throws Throwable
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        CassandraIncomingFile incoming = new CassandraIncomingFile(cfs, session,
                                                                   new StreamMessageHeader(cfs.metadata.id, self,
                                                                                           session.planId(), false,
                                                                                           0, 0, 0, null));
        CassandraStreamReceiver receiver = CassandraStreamReceiver.fromReceiver(session.getAggregator(cfs.metadata.id));
        try
        {
            incoming.read(new DataInputBuffer(serialized.nioBuffer(), false), MessagingService.current_version);
        }
        catch (Throwable t)
        {
            receiver.abort();
            throw t;
        }
        assertThat(incoming.isEntireSSTable()).isEqualTo(entire);
        receiver.received(incoming);
        receiver.finished();
    }

    /**
     * Rewrites the rows of {@code source} into the sstable {@code target}, with the host id and the commit log
     * intervals of the statistics of {@code source}.
     */
    public static void rewrite(ColumnFamilyStore cfs, SSTableReader source, Descriptor target, int partitions)
    {
        StatsMetadata sourceStats = source.getSSTableMetadata();
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
        {
            MetadataCollector collector = new MetadataCollector(cfs.metadata().comparator,
                                                                sourceStats.originatingHostId)
                                          .commitLogIntervals(sourceStats.commitLogIntervals);
            // closed before it commits (a failed append), the writer aborts and removes its files
            try (SSTableWriter writer = target.getFormat().getWriterFactory().builder(target)
                                              .setKeyCount(partitions)
                                              .setTableMetadataRef(cfs.metadata)
                                              .setMetadataCollector(collector)
                                              .setSerializationHeader(source.header)
                                              .addDefaultComponents(cfs.indexManager.listIndexGroups())
                                              .setSecondaryIndexGroups(cfs.indexManager.listIndexGroups())
                                              .build(txn, cfs);
                 ISSTableScanner scanner = source.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        writer.append(partition);
                    }
                }
                writer.prepareToCommit();
                txn.prepareToCommit();
                Throwables.maybeFail(writer.commit(txn.commit(null)));
            }
        }
    }

    /** Deletes the components of {@code descriptor} that exist, so that the start checks of the other tests pass. */
    public static void deleteComponents(Descriptor descriptor)
    {
        for (Component component : descriptor.discoverComponents())
            descriptor.fileFor(component).tryDelete();
    }

    /** Every partition of the sstable: its key, deletion and static row, then its unfiltereds. */
    public static List<Object> contentOf(SSTableReader sstable)
    {
        List<Object> content = new ArrayList<>();
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    content.add(partition.partitionKey());
                    content.add(partition.partitionLevelDeletion());
                    content.add(partition.staticRow());
                    while (partition.hasNext())
                        content.add(partition.next());
                }
            }
        }
        return content;
    }
}
