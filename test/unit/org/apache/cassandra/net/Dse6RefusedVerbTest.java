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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.filter.Filter;
import ch.qos.logback.core.read.ListAppender;
import ch.qos.logback.core.spi.FilterReply;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.net.ConnectionType.LARGE_MESSAGES;
import static org.apache.cassandra.net.ConnectionType.SMALL_MESSAGES;
import static org.apache.cassandra.net.MessagingService.VERSION_3014;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * DSE 6 compatibility mode: a request whose verb does not exist in the pre-4.0 dialect (repair, Paxos v2, ping, custom
 * verbs...) never reaches a DSE 6 peer. It is refused when it is serialized, and dropped cleanly: its callback fails at
 * once, the connection stays up, its reserved capacity is released once, the messages behind it are delivered. Every
 * refusal is counted for {@code nodetool compatstatus}.
 */
public class Dse6RefusedVerbTest
{
    private static final SocketFactory factory = new SocketFactory();
    private static final String PING_REFUSAL = "verb PING_REQ to a DSE 6 peer";

    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void startup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @AfterClass
    public static void cleanup() throws InterruptedException
    {
        factory.shutdownNow();
    }

    @Before
    public void dse6Mode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        DseCompatRefusalsCounters.clear();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        DseCompatRefusalsCounters.clear();
    }

    /**
     * A refused message queued on a connection that speaks the dialect: it fails to serialize, is dropped once with its
     * capacity released, and the message behind it is delivered on the same connection.
     */
    @Test
    public void refusedWhenSerializedOnAConnectionAtVersion11() throws Throwable
    {
        for (ConnectionType type : new ConnectionType[]{ SMALL_MESSAGES, LARGE_MESSAGES })
            refusedWhenSerialized(type);
    }

    /** The way a request takes from {@code sendWithCallback} to a peer known at 11: refused, its callback failed. */
    @Test
    public void refusedOnTheWayFromSendWithCallback() throws Throwable
    {
        InboundSockets inbound = new InboundSockets(new InboundConnectionSettings().withAcceptMessaging(null));
        inbound.open().sync();
        InetAddressAndPort endpoint = inbound.sockets().stream().map(s -> s.settings.bindAddress).findFirst().get();
        MessagingService messaging = MessagingService.instance();
        int minClusterVersionBefore = messaging.versions.minClusterVersion;
        messaging.versions.set(endpoint, VERSION_3014);
        ListAppender<ILoggingEvent> warnings = notSendingWarnings();
        try
        {
            CompletableFuture<RequestFailureReason> failure = new CompletableFuture<>();
            Message<PingRequest> ping = Message.out(Verb.PING_REQ, PingRequest.forSmall);
            messaging.sendWithCallback(ping, endpoint, failureCallback(failure));
            assertSame(RequestFailureReason.UNKNOWN, failure.get(30, TimeUnit.SECONDS));
            assertNull(messaging.callbacks.get(ping.id(), endpoint));
            assertEquals(1, DseCompatRefusals.count(PING_REFUSAL));
            assertTrue("at most one WARN", warnings.list.size() <= 1);
        }
        finally
        {
            detach(warnings);
            messaging.closeOutboundNow(endpoint);
            inbound.close().get(30, TimeUnit.SECONDS);
            forget(messaging, endpoint, minClusterVersionBefore);
        }
    }

    /** The WARN lines of refused verbs, rate-limited by the connection's no-spam logger. */
    private static ListAppender<ILoggingEvent> notSendingWarnings()
    {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.addFilter(new Filter<>()
        {
            @Override
            public FilterReply decide(ILoggingEvent event)
            {
                return event.getLevel() == Level.WARN && event.getFormattedMessage().contains("not sending")
                       ? FilterReply.NEUTRAL : FilterReply.DENY;
            }
        });
        appender.start();
        ((Logger) LoggerFactory.getLogger(OutboundConnection.class)).addAppender(appender);
        return appender;
    }

    private static void detach(ListAppender<ILoggingEvent> appender)
    {
        ((Logger) LoggerFactory.getLogger(OutboundConnection.class)).detachAppender(appender);
    }

    /**
     * With the mode off nothing is refused: a message to a peer recorded below 4.0 (which no handshake records without
     * the mode) is queued on a connection like any other, its callback left to its timeout.
     */
    @Test
    public void notRefusedWithTheModeOff() throws Throwable
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.78:7012");
        MessagingService messaging = MessagingService.instance();
        int minClusterVersionBefore = messaging.versions.minClusterVersion;
        messaging.versions.set(peer, VERSION_3014);
        try
        {
            CompletableFuture<RequestFailureReason> failure = new CompletableFuture<>();
            Message<PingRequest> ping = Message.out(Verb.PING_REQ, PingRequest.forSmall);
            messaging.sendWithCallback(ping, peer, failureCallback(failure));
            assertTrue("the message is queued on a connection", messaging.channelManagers.containsKey(peer));
            assertNotNull("its callback waits for its timeout", messaging.callbacks.get(ping.id(), peer));
            assertFalse(failure.isDone());
            assertEquals(0, DseCompatRefusals.count(PING_REFUSAL));
        }
        finally
        {
            messaging.closeOutboundNow(peer);
            forget(messaging, peer, minClusterVersionBefore);
        }
    }

    /**
     * Forgets the version of the peer and restores the lowest version of the cluster, which forgetting the last
     * remaining version leaves as it was.
     */
    private static void forget(MessagingService messaging, InetAddressAndPort peer, int minClusterVersionBefore)
    {
        messaging.versions.reset(peer);
        messaging.versions.minClusterVersion = minClusterVersionBefore;
    }

    private static RequestCallback<Object> failureCallback(CompletableFuture<RequestFailureReason> failure)
    {
        return new RequestCallback<Object>()
        {
            public void onResponse(Message<Object> msg)
            {
                failure.completeExceptionally(new AssertionError("no response expected"));
            }

            public boolean invokeOnFailure()
            {
                return true;
            }

            public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
            {
                failure.complete(failureReason);
            }
        };
    }

    private void refusedWhenSerialized(ConnectionType type) throws Throwable
    {
        InboundSockets inbound = new InboundSockets(new InboundConnectionSettings().withAcceptMessaging(null));
        inbound.open().sync();
        InetAddressAndPort endpoint = inbound.sockets().stream().map(s -> s.settings.bindAddress).findFirst().get();
        MessagingService.instance().versions.set(endpoint, VERSION_3014);
        CountDownLatch delivered = new CountDownLatch(1);
        Supplier<? extends IVerbHandler<?>> echoHandler = Verb.ECHO_REQ.unsafeSetHandler(() -> message -> delivered.countDown());
        OutboundConnectionSettings template = new OutboundConnectionSettings(endpoint).withDefaultReserveLimits()
                                                                                      .withSocketFactory(factory)
                                                                                      .withDefaults(ConnectionCategory.MESSAGING);
        ResourceLimits.EndpointAndGlobal reserve = new ResourceLimits.EndpointAndGlobal(new ResourceLimits.Concurrent(template.applicationSendQueueReserveEndpointCapacityInBytes),
                                                                                         template.applicationSendQueueReserveGlobalCapacityInBytes);
        OutboundConnection outbound = new OutboundConnection(type, template, reserve);
        ListAppender<ILoggingEvent> warnings = notSendingWarnings();
        try
        {
            // the connection is established at 11 when the message is serialized
            CompletableFuture<RequestFailureReason> failure = new CompletableFuture<>();
            Message<PingRequest> ping = Message.out(Verb.PING_REQ, PingRequest.forSmall);
            MessagingService.instance().callbacks.addWithExpiration(failureCallback(failure), ping, endpoint);
            outbound.enqueue(ping);
            outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));

            assertTrue(type + ": the message behind the refused one is delivered", delivered.await(30, TimeUnit.SECONDS));
            // its callback fails at once
            assertSame(type.toString(), RequestFailureReason.UNKNOWN, failure.get(10, TimeUnit.SECONDS));
            assertNull(MessagingService.instance().callbacks.get(ping.id(), endpoint));
            Util.spinAssertEquals(0, outbound::pendingCount, 10);
            assertEquals(type + " connection at the dialect", VERSION_3014, outbound.messagingVersion());
            assertEquals(type + " refused message dropped once", 1, outbound.errorCount());
            assertEquals(type + " error bytes: its canonical size", ping.serializedSize(MessagingService.current_version),
                         outbound.errorBytes());
            assertTrue(type + " at most one WARN", warnings.list.size() <= 1);
            assertEquals(type + " sent", 1, outbound.sentCount());
            assertEquals(type + " a single connection, no reconnect", 1, outbound.successfulConnections());
            assertTrue(outbound.isConnected());
            Util.spinAssertEquals(0L, () -> reserve.endpoint().using(), 10);
            assertEquals(1, DseCompatRefusals.count(PING_REFUSAL));
        }
        finally
        {
            detach(warnings);
            outbound.close(false).get(30, TimeUnit.SECONDS);
            inbound.close().get(30, TimeUnit.SECONDS);
            Verb.ECHO_REQ.unsafeSetHandler(echoHandler);
            MessagingService.instance().versions.reset(endpoint);
            DseCompatRefusalsCounters.clear();
        }
    }
}
