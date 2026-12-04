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

package org.apache.cassandra.streaming;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.TestChannel;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.streaming.async.NettyStreamingChannel;
import org.apache.cassandra.streaming.messages.PrepareSynMessage;
import org.apache.cassandra.streaming.messages.StreamInitMessage;
import org.apache.cassandra.streaming.messages.StreamMessage;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.net.TestChannel.REMOTE_ADDR;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A bulk load (sstableloader) is refused on the receiving node while the DSE 6 upgrade is in progress: the sender gets
 * a failed session, no session is created here, and the refusal is a WARN, not an error.
 */
public class StreamDeserializingTaskBulkLoadTest
{
    private static final int VERSION = MessagingService.current_version;

    private InternodeCompatibilityMode modeBefore;
    private StorageCompatibilityMode storageModeBefore;
    private TestChannel channel;
    private NettyStreamingChannel streamingChannel;

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setUp()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        DseCompatRefusals.reset();
        channel = new TestChannel();
        streamingChannel = new NettyStreamingChannel(channel, StreamingChannel.Kind.CONTROL);
        channel.pipeline().addLast("stream", streamingChannel);
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        DseCompatRefusals.reset();
        channel.close();
    }

    @Test
    public void aBulkLoadIsRefusedInDse6Mode() throws IOException
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        TimeUUID planId = nextTimeUUID();
        // the prepare message the sender writes right after the init one is never read
        channel.writeInbound(serialize(init(planId, StreamOperation.BULK_LOAD)), serialize(new PrepareSynMessage()));

        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger logger = (Logger) LoggerFactory.getLogger(StreamDeserializingTask.class);
        logger.addAppender(appender);
        try
        {
            new StreamDeserializingTask(null, streamingChannel, VERSION).run();
        }
        finally
        {
            logger.detachAppender(appender);
        }

        List<ILoggingEvent> logged = appender.list.stream()
                                     .filter(e -> e.getLevel().isGreaterOrEqual(Level.INFO))
                                     .collect(Collectors.toList());
        assertThat(logged).extracting(ILoggingEvent::getLevel).containsExactly(Level.WARN);
        assertThat(logged.get(0).getFormattedMessage())
        .contains("Refusing the stream #" + planId + " from ")
        .endsWith("bulk load is refused while the DSE 6 upgrade is in progress (storage_compatibility_mode: " +
                  "DSE_6_8); finish the upgrade of every node and switch to storage_compatibility_mode UPGRADING " +
                  "first");
        ByteBuf sent = channel.readOutbound();
        try
        {
            assertThat(sent.readableBytes()).isEqualTo(1);
            assertThat((int) sent.readByte()).isEqualTo(StreamMessage.Type.SESSION_FAILED.id);
        }
        finally
        {
            sent.release();
        }
        assertThat((Object) channel.readOutbound()).isNull();
        assertThat(StreamManager.instance.getReceivingStream(planId)).isNull();
        assertThat(channel.isOpen()).isFalse();
        assertThat(DseCompatRefusals.count(DseUpgradeGuards.BULK_LOAD)).isEqualTo(1);
    }

    @Test
    public void otherStreamsAndABulkLoadOutsideTheUpgradeAreNotRefused() throws IOException
    {
        StreamDeserializingTask task = new StreamDeserializingTask(null, streamingChannel, VERSION);
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        assertThat(task.refusedBulkLoad(init(nextTimeUUID(), StreamOperation.REPAIR))).isFalse();

        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        assertThat(task.refusedBulkLoad(init(nextTimeUUID(), StreamOperation.BULK_LOAD))).isFalse();

        assertThat((Object) channel.readOutbound()).isNull();
        assertThat(DseCompatRefusals.total()).isZero();
    }

    private static StreamInitMessage init(TimeUUID planId, StreamOperation operation)
    {
        return new StreamInitMessage(REMOTE_ADDR, 0, planId, operation, null, PreviewKind.NONE);
    }

    private static ByteBuf serialize(StreamMessage message) throws IOException
    {
        ByteBuffer buffer = ByteBuffer.allocate((int) StreamMessage.serializedSize(message, VERSION));
        StreamMessage.serialize(message, new StreamingDataOutputPlusFixed(buffer), VERSION, null);
        buffer.flip();
        return Unpooled.wrappedBuffer(buffer);
    }
}
