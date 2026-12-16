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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.as;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.STRING;

/**
 * A hint received in the DSE 5.1 storage mode that this node stores again: one for another host (from a decommissioning
 * node), or one for this node of a token it no longer owns, re-addressed to the replicas. When the mode's hints files
 * cannot hold it (a deletion time past 2038), it is refused, counted and answered with a failure, so that the sender
 * keeps it; outside the mode it is stored and acknowledged. A re-addressed hint no replica takes is acknowledged and
 * dropped in every mode, with a WARN.
 */
public class Dse51HintVerbHandlerTest
{
    private static final String KEYSPACE = "dse51_hint_verb_handler_test";
    private static final String TABLE = "table";

    private StorageCompatibilityMode storageBefore;
    private final List<Message<?>> sent = new ArrayList<>();
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeClass
    public static void defineSchema()
    {
        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
    }

    @Before
    public void save()
    {
        storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        MessagingService.instance().outboundSink.add((message, to) -> {
            sent.add(message);
            return false;
        });
        appender.start();
        handlerLogger().addAppender(appender);
    }

    @After
    public void restore()
    {
        handlerLogger().detachAppender(appender);
        MessagingService.instance().outboundSink.clear();
        DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
        HintsService.instance.deleteAllHints();
    }

    @Test
    public void aHintForAnotherHostThatTheModeRefusesIsAnsweredWithAFailure() throws IOException
    {
        UUID otherHost = UUID.randomUUID();
        Message<HintMessage> received = received(otherHost, "refused");
        long hints = StorageMetrics.totalHints.getCount();
        long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);

        HintVerbHandler.instance.doVerb(received);

        assertThat(DseCompatRefusals.count(Dse51Hints.REFUSED_HINT)).isEqualTo(refusedBefore + 1);
        assertThat(StorageMetrics.totalHints.getCount()).isEqualTo(hints);
        assertThat(HintsService.instance.getTotalHintsSize(otherHost)).isZero();
        assertAnswered(received, Verb.FAILURE_RSP);
    }

    @Test
    public void aHintForAnotherHostIsStoredAndAcknowledgedOutsideTheMode() throws IOException
    {
        UUID otherHost = UUID.randomUUID();
        Message<HintMessage> received = received(otherHost, "stored");
        long hints = StorageMetrics.totalHints.getCount();
        long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);

        HintVerbHandler.instance.doVerb(received);

        assertThat(DseCompatRefusals.count(Dse51Hints.REFUSED_HINT)).isEqualTo(refusedBefore);
        assertThat(StorageMetrics.totalHints.getCount()).isEqualTo(hints + 1);
        assertAnswered(received, Verb.HINT_RSP);
    }

    @Test
    public void aReaddressedHintThatTheModeRefusesIsAnsweredWithAFailure() throws IOException
    {
        readdressed(StorageCompatibilityMode.DSE_5_1, "readdressed-refused", Verb.FAILURE_RSP, 0, 1);
    }

    @Test
    public void aReaddressedHintIsStoredAndAcknowledgedOutsideTheMode() throws IOException
    {
        readdressed(StorageCompatibilityMode.NONE, "readdressed-stored", Verb.HINT_RSP, 1, 0);
    }

    /**
     * A hint re-addressed to replicas none of which takes a hint (hinted handoff disabled) is stored for no one, and
     * acknowledged in every mode with a WARN: a failure would make the sender resend it, and hold back its later hints,
     * until it expires.
     */
    @Test
    public void aReaddressedHintNoReplicaTakesIsAcknowledgedWithAWarning() throws IOException
    {
        boolean enabledBefore = DatabaseDescriptor.hintedHandoffEnabled();
        DatabaseDescriptor.setHintedHandoffEnabled(false);
        // past the interval of the WARN at each call, so that each mode logs it
        AtomicLong now = new AtomicLong(Clock.Global.nanoTime());
        NoSpamLogger.unsafeSetClock(() -> now.addAndGet(TimeUnit.HOURS.toNanos(1)));
        try
        {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_5_1,
                                                                                 StorageCompatibilityMode.DSE_6_8,
                                                                                 StorageCompatibilityMode.NONE })
            {
                sent.clear();
                appender.list.clear();
                readdressed(mode, "readdressed-to-none-" + mode, Verb.HINT_RSP, 0, 0);
                assertThat(appender.list).filteredOn(event -> event.getLevel() == Level.WARN)
                                         .map(ILoggingEvent::getFormattedMessage)
                                         .filteredOn(warning -> warning.startsWith("Dropping a hint from "))
                                         .as(mode.name())
                                         .singleElement(as(STRING))
                                         .contains("127.0.0.5", "which this node no longer owns: no replica takes");
            }
        }
        finally
        {
            NoSpamLogger.unsafeSetClock(Clock.Global::nanoTime);
            DatabaseDescriptor.setHintedHandoffEnabled(enabledBefore);
        }
    }

    /** A hint for this node of a key a down peer owns, re-addressed to the peer. */
    private void readdressed(StorageCompatibilityMode mode, String key, Verb answer, int stored, int refused)
    throws IOException
    {
        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.6");
        UUID peerHostId = UUID.randomUUID();
        Message<HintMessage> received = received(StorageService.instance.getLocalHostUUID(), key);
        long hints = StorageMetrics.totalHints.getCount();
        long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        try
        {
            metadata.updateNormalToken(received.payload.hint.mutation.key().getToken(), peer);
            metadata.updateHostId(peerHostId, peer);
            DatabaseDescriptor.setStorageCompatibilityMode(mode);

            HintVerbHandler.instance.doVerb(received);

            assertThat(DseCompatRefusals.count(Dse51Hints.REFUSED_HINT)).isEqualTo(refusedBefore + refused);
            assertThat(StorageMetrics.totalHints.getCount()).isEqualTo(hints + stored);
            assertAnswered(received, answer);
        }
        finally
        {
            metadata.removeEndpoint(peer);
        }
    }

    /** A hint for {@code hostId} of a row deletion past 2038, from another node. */
    private static Message<HintMessage> received(UUID hostId, String key) throws IOException
    {
        TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         key, "name");
        Hint hint = Hint.create(mutation, FBUtilities.now().toEpochMilli());
        return Message.builder(Verb.HINT_REQ, new HintMessage(hostId, hint))
                      .from(InetAddressAndPort.getByName("127.0.0.5"))
                      .build();
    }

    private static Logger handlerLogger()
    {
        return (Logger) LoggerFactory.getLogger(HintVerbHandler.class);
    }

    private void assertAnswered(Message<HintMessage> received, Verb answer)
    {
        assertThat(sent).singleElement()
                        .satisfies(response -> {
                            assertThat(response.verb()).isEqualTo(answer);
                            assertThat(response.id()).isEqualTo(received.id());
                        });
    }
}
