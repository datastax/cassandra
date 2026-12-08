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

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.io.IVersionedAsymmetricSerializer;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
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
        try
        {
            CompletableFuture<RequestFailureReason> failure = new CompletableFuture<>();
            Message<PingRequest> ping = Message.out(Verb.PING_REQ, PingRequest.forSmall);
            messaging.sendWithCallback(ping, endpoint, failureCallback(failure));
            assertSame(RequestFailureReason.UNKNOWN, failure.get(30, TimeUnit.SECONDS));
            assertNull(messaging.callbacks.get(ping.id(), endpoint));
            assertEquals(1, DseCompatRefusals.count(PING_REFUSAL));
        }
        finally
        {
            messaging.closeOutboundNow(endpoint);
            inbound.close().get(30, TimeUnit.SECONDS);
            forget(messaging, endpoint, minClusterVersionBefore);
        }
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
     * A verb of the dialect whose payload fails to serialize at 11: dropped as an error, not as a refusal. The error
     * bytes are its canonical size, since sizing it at 11 is what fails; the connection stays up and delivers the
     * message behind it.
     */
    @Test
    public void aFailedPre40SerializationCountsItsCanonicalSize() throws Throwable
    {
        Object failing = new Object();
        IVersionedSerializer<Object> serializer = new IVersionedSerializer<Object>()
        {
            public void serialize(Object payload, DataOutputPlus out, int version) throws IOException
            {
                serializedSize(payload, version);
            }

            public Object deserialize(DataInputPlus in, int version)
            {
                return noPayload;
            }

            public long serializedSize(Object payload, int version)
            {
                if (payload == failing && version == VERSION_3014)
                    throw new IllegalStateException("not serializable at " + version);
                return 0;
            }
        };
        InboundSockets inbound = new InboundSockets(new InboundConnectionSettings().withAcceptMessaging(null));
        inbound.open().sync();
        InetAddressAndPort endpoint = inbound.sockets().stream().map(s -> s.settings.bindAddress).findFirst().get();
        MessagingService messaging = MessagingService.instance();
        int minClusterVersionBefore = messaging.versions.minClusterVersion;
        messaging.versions.set(endpoint, VERSION_3014);
        CountDownLatch delivered = new CountDownLatch(1);
        Supplier<? extends IVerbHandler<?>> echoHandler =
            Verb.ECHO_REQ.unsafeSetHandler(() -> message -> delivered.countDown());
        Supplier<? extends IVersionedAsymmetricSerializer<?, ?>> echoSerializer =
            Verb.ECHO_REQ.unsafeSetSerializer(() -> serializer);
        OutboundConnectionSettings template = template(endpoint);
        OutboundConnection outbound = new OutboundConnection(SMALL_MESSAGES, template, reserve(template));
        try
        {
            Message<Object> message = Message.out(Verb.ECHO_REQ, failing);
            outbound.enqueue(message);
            outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));

            assertTrue("the message behind the failed one is delivered", delivered.await(30, TimeUnit.SECONDS));
            Util.spinAssertEquals(0, outbound::pendingCount, 10);
            assertEquals(VERSION_3014, outbound.messagingVersion());
            assertEquals("failed message dropped once", 1, outbound.errorCount());
            assertEquals("error bytes: its canonical size", message.serializedSize(MessagingService.current_version),
                         outbound.errorBytes());
            assertEquals("not a refusal", 0, DseCompatRefusals.total());
            assertEquals(1, outbound.sentCount());
            assertEquals("a single connection, no reconnect", 1, outbound.successfulConnections());
            assertTrue(outbound.isConnected());
        }
        finally
        {
            outbound.close(false).get(30, TimeUnit.SECONDS);
            inbound.close().get(30, TimeUnit.SECONDS);
            Verb.ECHO_REQ.unsafeSetSerializer(echoSerializer);
            Verb.ECHO_REQ.unsafeSetHandler(echoHandler);
            forget(messaging, endpoint, minClusterVersionBefore);
        }
    }

    private static OutboundConnectionSettings template(InetAddressAndPort endpoint)
    {
        return new OutboundConnectionSettings(endpoint).withDefaultReserveLimits()
                                                       .withSocketFactory(factory)
                                                       .withDefaults(ConnectionCategory.MESSAGING);
    }

    private static ResourceLimits.EndpointAndGlobal reserve(OutboundConnectionSettings template)
    {
        return new ResourceLimits.EndpointAndGlobal(
            new ResourceLimits.Concurrent(template.applicationSendQueueReserveEndpointCapacityInBytes),
            template.applicationSendQueueReserveGlobalCapacityInBytes);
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
        int minClusterVersionBefore = MessagingService.instance().versions.minClusterVersion;
        MessagingService.instance().versions.set(endpoint, VERSION_3014);
        CountDownLatch delivered = new CountDownLatch(1);
        Supplier<? extends IVerbHandler<?>> echoHandler =
            Verb.ECHO_REQ.unsafeSetHandler(() -> message -> delivered.countDown());
        OutboundConnectionSettings template = template(endpoint);
        ResourceLimits.EndpointAndGlobal reserve = reserve(template);
        OutboundConnection outbound = new OutboundConnection(type, template, reserve);
        try
        {
            // the connection is established at 11 when the message is serialized
            CompletableFuture<RequestFailureReason> failure = new CompletableFuture<>();
            Message<PingRequest> ping = Message.out(Verb.PING_REQ, PingRequest.forSmall);
            MessagingService.instance().callbacks.addWithExpiration(failureCallback(failure), ping, endpoint);
            outbound.enqueue(ping);
            outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));

            assertTrue(type + ": the message behind the refused one is delivered",
                       delivered.await(30, TimeUnit.SECONDS));
            // its callback fails at once
            assertSame(type.toString(), RequestFailureReason.UNKNOWN, failure.get(10, TimeUnit.SECONDS));
            assertNull(MessagingService.instance().callbacks.get(ping.id(), endpoint));
            Util.spinAssertEquals(0, outbound::pendingCount, 10);
            assertEquals(type + " connection at the dialect", VERSION_3014, outbound.messagingVersion());
            assertEquals(type + " refused message dropped once", 1, outbound.errorCount());
            assertEquals(type + " error bytes of the refusal", ping.serializedSize(MessagingService.current_version),
                         outbound.errorBytes());
            assertEquals(type + " sent", 1, outbound.sentCount());
            assertEquals(type + " a single connection, no reconnect", 1, outbound.successfulConnections());
            assertTrue(outbound.isConnected());
            Util.spinAssertEquals(0L, () -> reserve.endpoint().using(), 10);
            assertEquals(1, DseCompatRefusals.count(PING_REFUSAL));
        }
        finally
        {
            outbound.close(false).get(30, TimeUnit.SECONDS);
            inbound.close().get(30, TimeUnit.SECONDS);
            Verb.ECHO_REQ.unsafeSetHandler(echoHandler);
            forget(MessagingService.instance(), endpoint, minClusterVersionBefore);
            DseCompatRefusalsCounters.clear();
        }
    }
}
