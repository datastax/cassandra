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
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;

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
import com.google.common.collect.Iterables;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoop;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.concurrent.Future; // checkstyle: permit this import
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.DseFixtures.Handshake;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.AbstractNetworkTopologySnitch;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.HandshakeProtocol.Accept;
import org.apache.cassandra.net.HandshakeProtocol.ConfirmOutboundPre40;
import org.apache.cassandra.net.HandshakeProtocol.Initiate;
import org.apache.cassandra.net.OutboundConnectionInitiator.Result;
import org.apache.cassandra.net.OutboundConnectionInitiator.Result.MessagingSuccess;
import org.apache.cassandra.net.OutboundConnectionInitiator.SslFallbackConnectionType;
import org.apache.cassandra.net.OutboundConnectionSettings.Framing;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static org.apache.cassandra.locator.InetAddressAndPort.Serializer.inetAddressAndPortSerializer;
import static org.apache.cassandra.net.ConnectionType.SMALL_MESSAGES;
import static org.apache.cassandra.net.MessagingService.VERSION_30;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.apache.cassandra.net.OutboundConnectionInitiator.initiateMessaging;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.STRING;

/**
 * The pre-4.0 handshake of the DSE 6 compatibility mode, against the bytes real DSE nodes exchange
 * (the DSE fixtures), against a fake DSE storage port that answers as DSE's own code does, and over
 * real sockets: DSE's first message is answered with the 3.0.14 dialect and the third message completes
 * the handshake; our first message to a known DSE peer is the pre-4.0 one; a DSE reply to our 4.0-style
 * first message makes us reconnect at the dialect. With the mode off, every pre-4.0 byte sequence is
 * rejected.
 */
public class DseHandshakeTest
{
    private static final SocketFactory factory = new SocketFactory();
    /** What a DSE 6.9.7+ node answers when it overrides the requested version with its own: dse(6), relative 6 << 8. */
    private static final int DSE_697_HANDSHAKE_VERSION = 6 << 8;
    /** Flags bits 0-7 of a small-messages connection: category 2, framing CRC (id 2, bit 4). */
    private static final int SMALL_CRC_FLAGS = 0x12;
    /** The flags of our 4.0-style first message at the current version, accepting 4.0 to the current version. */
    private static final int CURRENT_FLAGS = SMALL_CRC_FLAGS | current_version << 8 | VERSION_40 << 16
                                             | current_version << 24;
    /** As {@link #CURRENT_FLAGS}, with 4.0 in the legacy byte. */
    private static final int VERSION_40_FLAGS = SMALL_CRC_FLAGS | VERSION_40 << 8 | VERSION_40 << 16
                                                | current_version << 24;
    /** DSE's first message for a streaming connection. */
    private static final byte[] DSE_FLAGGED_STREAMING = { (byte) 0xCA, 0x55, 0x2D, (byte) 0xFA, 3, 0, (byte) 0xFF, 8 };
    /** The method the injected rule calls as the answer to a pre-4.0 first message is written. */
    private static final String RECORD_WHEN_ANSWERED = "recordAnnouncedVersionWhenAnswered";

    /** The DSE version the peer announced, as recorded when our answer was written, set by the injected rule. */
    private static final AtomicInteger announcedVersionWhenAnswered = new AtomicInteger();

    private static StorageCompatibilityMode modeBefore;
    private int minClusterVersionBefore;

    @BeforeClass
    public static void startup()
    {
        // the system keyspace holds the saved peers
        SchemaLoader.prepareServer();
    }

    @AfterClass
    public static void cleanup() throws InterruptedException
    {
        factory.shutdownNow();
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        // resetting a version does not recompute the minimum when the map becomes empty: restored after each test
        minClusterVersionBefore = MessagingService.instance().versions.minClusterVersion;
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        MessagingService.instance().versions.minClusterVersion = minClusterVersionBefore;
        AnnouncedDsePeers.forgetAll();
    }

    private static void dse6()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(DSE_6_8);
    }

    private static void none()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    static byte[] bytes(ByteBuf buf)
    {
        byte[] out = new byte[buf.readableBytes()];
        buf.getBytes(buf.readerIndex(), out);
        buf.release();
        return out;
    }

    private static byte[] concat(byte[] a, byte[] b)
    {
        byte[] out = new byte[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    /** The complete 4.0-style first message: magic, flags, our address in the 4.0 layout, CRC of all that. */
    private static byte[] expected40StyleInitiate(int flags, InetAddressAndPort from) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeInt(0xCA552DFA);
            out.writeInt(flags);
            out.writeByte(6);
            out.write(from.getAddress().getAddress());
            out.writeShort(from.getPort());
            ByteBuffer body = out.asNewBuffer();
            out.writeInt(Crc.computeCrc32(body, 0, body.limit()));
            return out.toByteArray();
        }
    }

    // ---- message layouts, against the captured bytes ----

    @Test
    public void dseFirstMessageIsDecodedOnlyInDse6Mode() throws Exception
    {
        for (DseVersion version : DseVersion.values())
        {
            for (Handshake captured : DseFixtures.handshakes(version))
            {
                // the first message is followed on the wire by nothing until we answer; add bytes to prove the reader
                // stops after the 8 bytes of the pre-4.0 message
                ByteBuf buf = Unpooled.wrappedBuffer(concat(captured.msg1, new byte[]{ 1, 2, 3 }));
                dse6();
                Initiate initiate = Initiate.maybeDecode(buf);
                assertThat(initiate).as(version + " msg1 in DSE_6").isNotNull();
                assertThat(initiate.isPre40()).isTrue();
                assertThat(initiate.requestMessagingVersion).isEqualTo(DseCompat.DSE_VERSION_BYTE);
                assertThat(initiate.type).isEqualTo(ConnectionType.LEGACY_MESSAGES);
                assertThat(initiate.framing).isEqualTo(Framing.UNPROTECTED);
                assertThat(initiate.from).isNull();
                assertThat(buf.readerIndex()).as("exactly the 8 bytes of the pre-4.0 first message are consumed")
                                             .isEqualTo(8);

                none();
                ByteBuf again = Unpooled.wrappedBuffer(captured.msg1);
                assertThat(Initiate.maybeDecode(again)).as(version + " msg1 in NONE").isNull();
                assertThat(again.readerIndex()).isEqualTo(0);
            }
        }
    }

    @Test
    public void ourPre40FirstMessageRoundTrips() throws Exception
    {
        dse6();
        Initiate sent = new Initiate(DseCompat.DSE_DIALECT, null, SMALL_MESSAGES, Framing.UNPROTECTED, null);
        byte[] encoded = bytes(sent.encode());
        // magic, then flags: version 11 in bits 8-15, small messages (2) in bits 0-1, no framing bits, no min/max
        assertThat(encoded).containsExactly(0xCA, 0x55, 0x2D, 0xFA, 0x00, 0x00, 0x0B, 0x02);

        Initiate decoded = Initiate.maybeDecode(Unpooled.wrappedBuffer(encoded));
        assertThat(decoded).isEqualTo(sent);
        assertThat(decoded.isPre40()).isTrue();
        assertThat(decoded.requestMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);

        none();
        assertThat(Initiate.maybeDecode(Unpooled.wrappedBuffer(encoded))).isNull();
    }

    /**
     * DSE's first message with compression (CMP bit, bit 2) selects the legacy LZ4 stream; the streaming bit is kept.
     */
    @Test
    public void dseFlaggedFirstMessageFlags() throws Exception
    {
        dse6();
        byte[] firstMessage = { (byte) 0xCA, 0x55, 0x2D, (byte) 0xFA, 6, 0, (byte) 0xFF, 4 };
        Initiate compressed = Initiate.maybeDecode(Unpooled.wrappedBuffer(firstMessage));
        assertThat(compressed.isPre40()).isTrue();
        assertThat(compressed.framing).isEqualTo(Framing.LZ4);
        assertThat(compressed.type).isEqualTo(ConnectionType.LEGACY_MESSAGES);
        Initiate streaming = Initiate.maybeDecode(Unpooled.wrappedBuffer(DSE_FLAGGED_STREAMING));
        assertThat(streaming.isPre40()).isTrue();
        assertThat(streaming.type).isEqualTo(ConnectionType.STREAMING);
    }

    /**
     * Plain pre-4.0 first messages at 10, 11 and 12 (DSE once it has stored OSS_40 for us) are pre-4.0 only in DSE_6
     * mode.
     */
    @Test
    public void plainFirstMessagesUpTo12AreDecodedOnlyInDse6Mode() throws Exception
    {
        for (int version = VERSION_30; version <= VERSION_40; version++)
        {
            byte[] encoded = plainFirstMessage(version);
            dse6();
            Initiate decoded = Initiate.maybeDecode(Unpooled.wrappedBuffer(encoded));
            assertThat(decoded.isPre40()).as("version " + version).isTrue();
            assertThat(decoded.requestMessagingVersion).isEqualTo(version);
            none();
            assertThat(Initiate.maybeDecode(Unpooled.wrappedBuffer(encoded))).as("version " + version).isNull();
        }
    }

    /**
     * The encryption pre-check looks a pre-4.0 peer up by IP address and default storage port, not its ephemeral source
     * port.
     */
    @Test
    public void pre40EncryptionCheckUsesTheDefaultStoragePort() throws Exception
    {
        InetSocketAddress remote = new InetSocketAddress(InetAddressAndPort.getByName("127.0.0.80").getAddress(),
                                                         54321);
        InetAddressAndPort checked = Iterables.getOnlyElement(
            InboundConnectionInitiator.Handler.pre40EncryptionCheckAddresses(remote));
        assertThat(checked.getAddress()).isEqualTo(remote.getAddress());
        assertThat(checked.getPort()).isEqualTo(DatabaseDescriptor.getStoragePort());
    }

    /**
     * Where the encryption options require encryption for the peer, an unencrypted pre-4.0 connection is refused: a
     * DSE-flagged first message on the socket's IP address before we answer it (no second message, the channel closed,
     * nothing recorded), a plain one on the broadcast address the third message names, after our answer, whatever
     * address it comes from, or before any answer with {@code internode_encryption: all}.
     */
    @Test
    public void unencryptedPre40ConnectionsAreRefusedWhereEncryptionIsRequired() throws Exception
    {
        dse6();
        InetAddressAndPort namedPeer = withDefaultPort("127.0.0.13");
        byte[] third = bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT, namedPeer).encode());

        // a flagged first message, every peer must encrypt: refused before any answer
        Refused before = refusedWithEncryptionFor(peer -> true, flaggedMsg1(DseVersion.DSE_6_8_65), third);
        assertThat(before.replies).isEmpty();
        assertThat(before.open).isFalse();
        assertThat(before.warnings).containsExactly("peer " + ABANDONING_PEER +
                                                    " attempted to establish an unencrypted pre-4.0 connection");
        assertThat(MessagingService.instance().versions.knows(namedPeer)).isFalse();

        // a plain first message with internode_encryption: all: refused before any answer
        ServerEncryptionOptions all = new ServerEncryptionOptions()
                                      .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all);
        assertRefusedBeforeAnswer(refusedWith(all, plainFirstMessage(DseCompat.DSE_DIALECT), third));

        // a plain first message, every peer must encrypt: answered, then refused on the third message
        Refused after = refusedWithEncryptionFor(peer -> true, plainFirstMessage(DseCompat.DSE_DIALECT), third);
        assertThat(after.replies).hasSize(1);
        assertThat(after.replies.get(0)).containsExactly(0, 0, 0, DseCompat.DSE_DIALECT);
        assertThat(after.open).isFalse();
        assertThat(after.warnings).containsExactly("peer " + ABANDONING_PEER + " attempted to establish an " +
                                                   "unencrypted connection (broadcast address " + namedPeer + ')');
        assertThat(MessagingService.instance().versions.knows(namedPeer)).isFalse();

        // every peer but the one the third message names must, as the address a DSE 5.1 node connects from can be
        // another address of its host: the handshake completes
        Refused accepted = refusedWithEncryptionFor(peer -> !peer.equals(namedPeer),
                                                    plainFirstMessage(DseCompat.DSE_DIALECT), third);
        try
        {
            assertThat(accepted.replies).hasSize(1);
            assertThat(accepted.replies.get(0)).containsExactly(0, 0, 0, DseCompat.DSE_DIALECT);
            assertThat(accepted.open).isTrue();
            assertThat(accepted.warnings).isEmpty();
            assertThat(MessagingService.instance().versions.getRaw(namedPeer)).isEqualTo(DseCompat.DSE_DIALECT);
        }
        finally
        {
            MessagingService.instance().versions.reset(namedPeer);
            // the established connection created the inbound handlers of the peer; its channel is closed by now
            MessagingService.instance().removeInbound(namedPeer);
        }
    }

    /**
     * With {@code internode_encryption: dc}, a peer of the local data center that connects from an address other than
     * its broadcast address (its listen address, as within a region with Ec2MultiRegionSnitch) completes an
     * unencrypted pre-4.0 handshake from a DSE-flagged first message once it gossips that listen address, as
     * {@code INTERNAL_IP} (DSE) or {@code INTERNAL_ADDRESS_AND_PORT}: the snitch knows it by its broadcast address.
     * From an address no known peer has, the connection is refused before any answer.
     */
    @Test
    public void unencryptedPre40ConnectionFromTheListenAddressOfALocalPeerIsAccepted() throws Exception
    {
        dse6();
        InetAddressAndPort broadcast = withDefaultPort("127.0.0.13");
        InetAddressAndPort listen = withDefaultPort(ABANDONING_PEER.getAddress().getHostAddress());
        ServerEncryptionOptions encryption = new ServerEncryptionOptions()
                                             .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.dc);
        byte[] first = flaggedMsg1(DseVersion.DSE_6_9_26);
        byte[] third = bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT, broadcast).encode());
        IEndpointSnitch snitchBefore = withSnitchPlacing(Map.of(broadcast, "DC1:RAC1"));
        try
        {
            Refused unknown = refusedWith(encryption, first, third);
            assertThat(unknown.replies).isEmpty();
            assertThat(unknown.open).isFalse();
            assertThat(unknown.warnings).containsExactly("peer " + ABANDONING_PEER +
                                                         " attempted to establish an unencrypted pre-4.0 connection");

            // a DSE peer gossips its listen address as INTERNAL_IP only
            gossipListenAddressAsInternalIp(broadcast, listen);
            assertAccepted(refusedWith(encryption, first, third), broadcast);
            annulEndpoints(broadcast);

            Gossiper.runInGossipStageBlocking(() -> {
                Gossiper.instance.initializeNodeUnsafe(broadcast, UUID.randomUUID(), VERSION_40, 1);
                Gossiper.instance.getEndpointStateForEndpoint(broadcast).addApplicationState(
                    ApplicationState.INTERNAL_ADDRESS_AND_PORT,
                    StorageService.instance.valueFactory.internalAddressAndPort(listen));
            });
            assertAccepted(refusedWith(encryption, first, third), broadcast);
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(snitchBefore);
            annulEndpoints(broadcast);
        }
    }

    /**
     * After a restart, before any gossip of the peer, the preferred IP saved for it (as imported from DSE's nodes file)
     * maps the listen address it connects from to its broadcast address.
     */
    @Test
    public void unencryptedPre40ConnectionFromTheSavedPreferredIpOfALocalPeerIsAccepted() throws Exception
    {
        dse6();
        InetAddressAndPort broadcast = withDefaultPort("127.0.0.13");
        InetAddressAndPort listen = withDefaultPort(ABANDONING_PEER.getAddress().getHostAddress());
        ServerEncryptionOptions encryption = new ServerEncryptionOptions()
                                             .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.dc);
        byte[] third = bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT, broadcast).encode());
        IEndpointSnitch snitchBefore = withSnitchPlacing(Map.of(broadcast, "DC1:RAC1"));
        Nodes.peers().update(broadcast, peer -> peer.setPreferredAddressAndPort(listen), true);
        try
        {
            assertThat(Gossiper.instance.getEndpointStateForEndpoint(broadcast)).isNull();
            assertAccepted(refusedWith(encryption, flaggedMsg1(DseVersion.DSE_6_9_26), third), broadcast);
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(snitchBefore);
            Nodes.peers().remove(broadcast, true, true);
        }
    }

    /**
     * The listen address of a peer of another data center, or, with {@code internode_encryption: rack}, of another
     * rack, does not spare it the encryption. A peer of the local rack that gossips the same listen address as such a
     * peer connects in plain text from it.
     */
    @Test
    public void unencryptedPre40ConnectionFromTheListenAddressOfAPeerThatMustEncryptIsRefused() throws Exception
    {
        dse6();
        InetAddressAndPort local = withDefaultPort("127.0.0.13");
        InetAddressAndPort otherRack = withDefaultPort("127.0.0.14");
        InetAddressAndPort otherDc = withDefaultPort("127.0.0.15");
        InetAddressAndPort listen = withDefaultPort(ABANDONING_PEER.getAddress().getHostAddress());
        ServerEncryptionOptions dc = new ServerEncryptionOptions()
                                     .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.dc);
        ServerEncryptionOptions rack = new ServerEncryptionOptions()
                                       .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.rack);
        IEndpointSnitch snitchBefore = withSnitchPlacing(Map.of(local, "DC1:RAC1",
                                                                otherRack, "DC1:RAC2",
                                                                otherDc, "DC2:RAC1"));
        byte[] first = flaggedMsg1(DseVersion.DSE_6_9_26);
        try
        {
            gossipListenAddressAsInternalIp(otherDc, listen);
            assertRefusedBeforeAnswer(refusedWith(dc, first, thirdFrom(otherDc)));
            annulEndpoints(otherDc);

            gossipListenAddressAsInternalIp(otherRack, listen);
            assertRefusedBeforeAnswer(refusedWith(rack, first, thirdFrom(otherRack)));
            assertAccepted(refusedWith(dc, first, thirdFrom(otherRack)), otherRack);

            // two peers gossip the same listen address
            gossipListenAddressAsInternalIp(local, listen);
            assertAccepted(refusedWith(rack, first, thirdFrom(local)), local);
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(snitchBefore);
            annulEndpoints(local, otherRack, otherDc);
        }
    }

    private static byte[] thirdFrom(InetAddressAndPort peer)
    {
        return bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT, peer).encode());
    }

    private static void assertRefusedBeforeAnswer(Refused refused)
    {
        assertThat(refused.replies).isEmpty();
        assertThat(refused.open).isFalse();
        assertThat(refused.warnings).containsExactly("peer " + ABANDONING_PEER +
                                                     " attempted to establish an unencrypted pre-4.0 connection");
    }

    /** A peer known to gossip with only its listen address, as {@code INTERNAL_IP} (DSE 5.1). */
    private static void gossipListenAddressAsInternalIp(InetAddressAndPort peer, InetAddressAndPort listen)
    {
        Gossiper.runInGossipStageBlocking(() -> {
            Gossiper.instance.initializeUnreachableNodeUnsafe(peer);
            Gossiper.instance.getEndpointStateForEndpoint(peer).addApplicationState(
                ApplicationState.INTERNAL_IP, StorageService.instance.valueFactory.internalIP(listen.getAddress()));
        });
    }

    /**
     * Installs a snitch that, as GossipingPropertyFileSnitch, knows this node (DC1, RAC1) and the peers given, by
     * broadcast address, as {@code dc:rack}, and places any other address in an unknown data center; returns the
     * snitch it replaces.
     */
    private static IEndpointSnitch withSnitchPlacing(Map<InetAddressAndPort, String> peers)
    {
        IEndpointSnitch snitch = new AbstractNetworkTopologySnitch()
        {
            @Override
            public String getRack(InetAddressAndPort endpoint)
            {
                return placement(endpoint)[1];
            }

            @Override
            public String getDatacenter(InetAddressAndPort endpoint)
            {
                return placement(endpoint)[0];
            }

            private String[] placement(InetAddressAndPort endpoint)
            {
                if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
                    return new String[]{ "DC1", "RAC1" };
                return peers.getOrDefault(endpoint, "UNKNOWN_DC:UNKNOWN_RACK").split(":");
            }
        };
        IEndpointSnitch before = DatabaseDescriptor.getEndpointSnitch();
        DatabaseDescriptor.setEndpointSnitch(snitch);
        return before;
    }

    private static void assertAccepted(Refused accepted, InetAddressAndPort peer)
    {
        try
        {
            assertThat(accepted.warnings).isEmpty();
            assertThat(accepted.replies).hasSize(1);
            assertThat(accepted.replies.get(0)).containsExactly(0, 0, 0, DseCompat.DSE_DIALECT);
            assertThat(accepted.open).isTrue();
        }
        finally
        {
            MessagingService.instance().versions.reset(peer);
            MessagingService.instance().removeInbound(peer);
        }
    }

    /**
     * The third message of a pre-4.0 handshake names an address of 4 or 16 bytes, without a port: any other size (the
     * 4.0 layout with a port, or garbage) closes the connection with a warning, and nothing is recorded; a truncated
     * message waits for the rest.
     */
    @Test
    public void thirdMessageWithAnAddressOfAnotherSizeIsRefused() throws Exception
    {
        dse6();
        for (int size : new int[]{ 0, 6, 7, 18, 255 })
        {
            ByteBuffer third = ByteBuffer.allocate(5 + size);
            third.putInt(DseCompat.DSE_DIALECT).put((byte) size);
            Refused refused = refusedWithEncryptionFor(peer -> false, plainFirstMessage(DseCompat.DSE_DIALECT),
                                                       third.array());
            assertThat(refused.replies).as("size " + size).hasSize(1);
            assertThat(refused.open).as("size " + size).isFalse();
            assertThat(refused.warnings).containsExactly("peer " + ABANDONING_PEER + " sent a third message of the " +
                                                         "pre-4.0 handshake with an address of " + size +
                                                         " bytes, neither IPv4 nor IPv6; closing");
        }

        // a truncated message: not complete yet, nothing decided
        byte[] whole = bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT,
                                                      InetAddressAndPort.getByName("127.0.0.14")).encode());
        byte[] cut = Arrays.copyOf(whole, whole.length - 1);
        assertThat(ConfirmOutboundPre40.maybeDecode(Unpooled.wrappedBuffer(cut))).isNull();
        assertThat(ConfirmOutboundPre40.maybeDecode(Unpooled.wrappedBuffer(Arrays.copyOf(whole, 4)))).isNull();
    }

    /** What our inbound handler did with a pre-4.0 handshake, refused or not. */
    private static final class Refused
    {
        final List<byte[]> replies = new ArrayList<>();
        final List<String> warnings = new ArrayList<>();
        boolean open;
    }

    /**
     * Feeds the messages to our inbound handler, with encryption options that require encryption for the given peers.
     */
    private static Refused refusedWithEncryptionFor(Predicate<InetAddressAndPort> mustEncrypt, byte[]... received)
    {
        ServerEncryptionOptions encryption = new ServerEncryptionOptions()
        {
            @Override
            public boolean shouldEncrypt(InetAddressAndPort endpoint)
            {
                return mustEncrypt.test(endpoint);
            }
        };
        return refusedWith(encryption, received);
    }

    /** Feeds the messages to our inbound handler, with the encryption options given. */
    private static Refused refusedWith(ServerEncryptionOptions encryption, byte[]... received)
    {
        InboundConnectionSettings settings = new InboundConnectionSettings()
                                             .withBindAddress(FBUtilities.getLocalAddressAndPort())
                                             .withEncryption(encryption)
                                             .withDefaults();
        Logger initiatorLogger = (Logger) LoggerFactory.getLogger(InboundConnectionInitiator.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        initiatorLogger.addAppender(appender);
        InboundChannel channel = new InboundChannel();
        Refused result = new Refused();
        try
        {
            channel.pipeline().addLast("handshake", new InboundConnectionInitiator.Handler(settings));
            for (byte[] bytes : received)
            {
                // a refused connection is closed: what the peer sends after that never reaches the handler
                if (!channel.isOpen())
                    break;
                channel.writeInbound(Unpooled.wrappedBuffer(bytes));
            }
            ByteBuf reply;
            while ((reply = channel.readOutbound()) != null)
                result.replies.add(bytes(reply));
            result.open = channel.isOpen();
            for (ILoggingEvent event : appender.list)
                if (event.getLevel() == Level.WARN && event.getFormattedMessage().contains(ABANDONING_PEER.toString()))
                    result.warnings.add(event.getFormattedMessage());
        }
        finally
        {
            channel.finishAndReleaseAll();
            initiatorLogger.detachAppender(appender);
        }
        return result;
    }

    /**
     * In DSE_6 mode the 4.0-style first message carries the requested version in the legacy byte; with NONE,
     * acceptVersions.min.
     */
    @Test
    public void our40StyleFirstMessageCarriesTheRequestedVersionOnlyInDse6Mode() throws Exception
    {
        InetAddressAndPort from = InetAddressAndPort.getByName("127.0.0.1:7012");
        AcceptVersions accept = new AcceptVersions(VERSION_40, current_version);

        dse6();
        Initiate dse = new Initiate(current_version, accept, SMALL_MESSAGES, Framing.CRC, from);
        byte[] dseBytes = bytes(dse.encode());
        assertThat(dseBytes).containsExactly(expected40StyleInitiate(CURRENT_FLAGS, from));
        // what a 4.0+ node of this software makes of it: the same message, the legacy byte kept
        Initiate decoded = Initiate.maybeDecode(Unpooled.wrappedBuffer(dseBytes));
        assertThat(decoded).isEqualTo(dse);
        assertThat(decoded.acceptVersions).isEqualTo(accept);
        none();
        assertThat(Initiate.maybeDecode(Unpooled.wrappedBuffer(dseBytes))).isEqualTo(dse);

        // NONE: the byte is acceptVersions.min
        Initiate plain = new Initiate(accept, SMALL_MESSAGES, Framing.CRC, from);
        assertThat(bytes(plain.encode())).containsExactly(expected40StyleInitiate(VERSION_40_FLAGS, from));
    }

    @Test
    public void ourSecondMessageToDseIsTheDialectOnly()
    {
        byte[] reply = bytes(Accept.respondPre40(DseCompat.DSE_DIALECT, Unpooled.buffer(4).alloc()));
        assertThat(reply).containsExactly(0, 0, 0, DseCompat.DSE_DIALECT);
    }

    @Test
    public void thirdMessageOfDseIsDecodedAsVersionAndAddress() throws Exception
    {
        dse6(); // the pre-4.0 address layout is read in DSE 6 compatibility mode only
        for (DseVersion version : DseVersion.values())
        {
            for (Handshake captured : DseFixtures.handshakes(version))
            {
                ByteBuf buf = Unpooled.wrappedBuffer(captured.msg3);
                ConfirmOutboundPre40 confirm = ConfirmOutboundPre40.maybeDecode(buf);
                assertThat(confirm).isNotNull();
                // DSE to DSE: its own version, relative << 8; the address is the connecting node, without port
                assertThat(confirm.maxMessagingVersion).isEqualTo(version.relativeMessagingVersion << 8);
                assertThat(confirm.from.getAddress().getHostAddress()).isEqualTo(captured.client);
                // the reader stops after the address: DSE's parameters block is left untouched
                int consumed = 4 + 1 + confirm.from.getAddress().getAddress().length;
                assertThat(buf.readerIndex()).isEqualTo(consumed);
                assertThat(captured.msg3.length).as("the capture holds a parameters block after the address")
                                                .isGreaterThan(consumed);
            }
        }
        // what we send: the dialect and our address, 9 bytes for IPv4, decodable by the same reader
        InetAddressAndPort us = InetAddressAndPort.getByName("192.168.57.21:7000");
        byte[] ours = bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT, us).encode());
        assertThat(ours).containsExactly(0, 0, 0, 11, 4, 192, 168, 57, 21);
        ConfirmOutboundPre40 decoded = ConfirmOutboundPre40.maybeDecode(Unpooled.wrappedBuffer(ours));
        assertThat(decoded.maxMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
        assertThat(decoded.from.getAddress()).isEqualTo(us.getAddress());
    }

    @Test
    public void dseSecondMessageToOur40StyleFirstMessageMeansReconnectAtTheDialect() throws Exception
    {
        byte[] hcdReply = { 0, 0, 0, 11 };  // a peer already at the dialect

        dse6();
        for (DseVersion version : DseVersion.values())
        {
            for (Handshake captured : DseFixtures.handshakes(version))
            {
                // the captured second message: relative << 8
                assertThat(ByteBuffer.wrap(captured.msg2).getInt()).isEqualTo(version.relativeMessagingVersion << 8);
                Accept accept = Accept.maybeDecode(Unpooled.wrappedBuffer(captured.msg2), current_version);
                assertThat(accept).isNotNull();
                assertThat(accept.useMessagingVersion).isEqualTo(0);
                assertThat(accept.maxMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);

                none();
                assertThat(Accept.maybeDecode(Unpooled.wrappedBuffer(captured.msg2), current_version))
                .as("4 bytes are 'not yet' with NONE").isNull();
                dse6();
            }
        }
        Accept fromHcd = Accept.maybeDecode(Unpooled.wrappedBuffer(hcdReply), current_version);
        assertThat(fromHcd.useMessagingVersion).isEqualTo(0);
        assertThat(fromHcd.maxMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
        // and to our pre-4.0 first message, the peer echoes the dialect
        Accept echoed = Accept.maybeDecode(Unpooled.wrappedBuffer(hcdReply), DseCompat.DSE_DIALECT);
        assertThat(echoed.useMessagingVersion).isEqualTo(0);
        assertThat(echoed.maxMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);

        none();
        assertThat(Accept.maybeDecode(Unpooled.wrappedBuffer(hcdReply), current_version)).isNull();
    }

    /** A real 12-byte 4.0-style Accept is decoded the same way in both modes, whatever its first int (12 or more). */
    @Test
    public void fortyStyleAcceptIsUnchangedInDse6Mode() throws Exception
    {
        for (int peerMax : new int[]{ VERSION_40, MessagingService.VERSION_50, current_version })
        {
            byte[] encoded = bytes(new Accept(VERSION_40, peerMax).encode(Unpooled.buffer(12).alloc()));
            assertThat(encoded).hasSize(12);
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ modeBefore, DSE_6_8 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                // only 4 bytes so far: a 4.0 reply is not complete yet in either mode
                assertThat(Accept.maybeDecode(Unpooled.wrappedBuffer(encoded, 0, 4), current_version))
                .as(mode + " " + peerMax).isNull();
                ByteBuf buf = Unpooled.wrappedBuffer(encoded);
                Accept accept = Accept.maybeDecode(buf, current_version);
                assertThat(accept.useMessagingVersion).as(mode + " " + peerMax).isEqualTo(VERSION_40);
                assertThat(accept.maxMessagingVersion).isEqualTo(peerMax);
                assertThat(buf.readerIndex()).isEqualTo(12);
            }
        }
    }

    /** The pre-4.0 address layout (size 4 or 16, no port) is read only in DSE_6 mode; with NONE it is refused. */
    @Test
    public void pre40AddressLayoutOnlyInDse6Mode() throws Exception
    {
        byte[] pre40 = { 4, 10, 0, 0, 7 };
        dse6();
        try (DataInputBuffer in = new DataInputBuffer(pre40))
        {
            assertThat(inetAddressAndPortSerializer.deserialize(in, VERSION_30).getAddress().getHostAddress())
            .isEqualTo("10.0.0.7");
        }
        assertThat(inetAddressAndPortSerializer.extract(ByteBuffer.wrap(pre40), 0).getAddress().getHostAddress())
        .isEqualTo("10.0.0.7");

        none();
        try (DataInputBuffer in = new DataInputBuffer(pre40))
        {
            assertThatThrownBy(() -> inetAddressAndPortSerializer.deserialize(in, VERSION_40))
            .isInstanceOf(AssertionError.class).hasMessage("pre-4.0 serialization size 4");
        }
        assertThatThrownBy(() -> inetAddressAndPortSerializer.extract(ByteBuffer.wrap(pre40), 0))
        .isInstanceOf(AssertionError.class).hasMessage("Unexpected pre-4.0 InetAddressAndPort size 4");
    }

    // ---- over real sockets, against our own inbound side ----

    private static InboundSockets openInbound() throws Exception
    {
        InboundSockets inbound = new InboundSockets(new InboundConnectionSettings().withAcceptMessaging(null));
        inbound.open();
        return inbound;
    }

    private static InetAddressAndPort bindAddress(InboundSockets inbound)
    {
        return inbound.sockets().stream().map(s -> s.settings.bindAddress).findFirst().get();
    }

    private static void awaitKnown(InetAddressAndPort peer)
    {
        Util.spinAssertEquals("pipeline set up for the DSE peer", true,
                              () -> MessagingService.instance().versions.knows(peer), 10, TimeUnit.SECONDS);
    }

    /**
     * A peer sending DSE's flagged first message connects to us: that first message, our 4-byte answer, its third
     * message, the connection is established at 11, as with DSE 6.9.26 (DSE 6.8.65 reconnects at 11 instead of sending
     * the third message).
     */
    @Test
    public void dseNodeConnectsToUs() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        // the third message carries the address only: the peer is recorded with the default storage port
        InetAddressAndPort dsePeer = withDefaultPort("127.0.0.77");
        CountDownLatch delivered = new CountDownLatch(1);
        Predicate<Message<?>> sink = message -> {
            if (message.verb() != Verb.ECHO_REQ || !message.from().equals(dsePeer))
                return true;
            delivered.countDown();
            return false;
        };
        MessagingService.instance().inboundSink.add(sink);
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            Handshake captured = DseFixtures.handshakes(DseVersion.DSE_6_9_26).get(0);
            try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
            {
                socket.setSoTimeout(10_000);
                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                DataInputStream in = new DataInputStream(socket.getInputStream());
                out.write(captured.msg1); // CA 55 2D FA 06 00 FF 00
                out.flush();
                byte[] reply = new byte[4];
                in.readFully(reply);
                assertThat(reply).containsExactly(0, 0, 0, DseCompat.DSE_DIALECT);
                // a peer that confirms at the version we answered after a flagged first message, with its address, as
                // DSE 6.9.26 does; not what DSE 6.8.65 does, which closes this socket and reconnects at 11
                // DSE writes its first message right after the third message: one read can carry both, and the bytes
                // after the third message must reach the messaging pipeline
                byte[] third = bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT, dsePeer).encode());
                out.write(concat(third, echoAt11(dsePeer)));
                out.flush();
                awaitKnown(dsePeer);
                assertThat(MessagingService.instance().versions.getRaw(dsePeer)).isEqualTo(DseCompat.DSE_DIALECT);
                assertThat(delivered.await(10, TimeUnit.SECONDS)).as("the message sent with the third message")
                                                                 .isTrue();
            }
        }
        finally
        {
            MessagingService.instance().inboundSink.remove(sink);
            MessagingService.instance().versions.reset(dsePeer);
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /** An echo request from {@code from}, serialized at the dialect as DSE writes it. */
    private static byte[] echoAt11(InetAddressAndPort from) throws IOException
    {
        Message<NoPayload> echo = Message.builder(Verb.ECHO_REQ, noPayload).from(from).build();
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            Message.serializer.serialize(echo, out, DseCompat.DSE_DIALECT);
            return out.toByteArray();
        }
    }

    /**
     * A pre-4.0 handshake with our inbound side: the given first message, our answer, then the third message naming
     * {@code peer}.
     */
    private static void pre40HandshakeFrom(InetAddressAndPort endpoint, byte[] firstMessage,
                                           InetAddressAndPort peer) throws Exception
    {
        pre40HandshakeFrom(endpoint, firstMessage, peer, peer);
    }

    /**
     * As {@link #pre40HandshakeFrom(InetAddressAndPort, byte[], InetAddressAndPort)}, from {@code source}'s address.
     */
    private static void pre40HandshakeFrom(InetAddressAndPort endpoint, byte[] firstMessage, InetAddressAndPort source,
                                           InetAddressAndPort peer) throws Exception
    {
        try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort(), source.getAddress(), 0))
        {
            socket.setSoTimeout(10_000);
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            out.write(firstMessage);
            out.flush();
            assertThat(new DataInputStream(socket.getInputStream()).readInt()).isEqualTo(DseCompat.DSE_DIALECT);
            out.write(bytes(new ConfirmOutboundPre40(DseCompat.DSE_DIALECT, peer).encode()));
            out.flush();
            // the pipeline is set up after the version is recorded, or kept
            Util.spinAssertEquals("pipeline set up for " + peer, true,
                                  () -> MessagingService.instance().messageHandlers.containsKey(peer),
                                  10, TimeUnit.SECONDS);
        }
    }

    /** The address a third message names: no port, so the default storage port. */
    private static InetAddressAndPort withDefaultPort(String ip) throws Exception
    {
        return InetAddressAndPort.getByAddress(InetAddressAndPort.getByName(ip).getAddress());
    }

    /** A plain pre-4.0 first message at {@code version}, as our own pre-4.0 encoder writes it (small messages). */
    static byte[] plainFirstMessage(int version)
    {
        return new byte[]{ (byte) 0xCA, 0x55, 0x2D, (byte) 0xFA, 0, 0, (byte) version, 2 };
    }

    /**
     * DSE's flagged first message, a pre-4.0 one requesting 12 (DSE once it has stored 12 for us) and a plain one at
     * 11 all complete the handshake at the dialect when a third message follows on the same socket, as DSE 6.9.26
     * sends it, and record the peer at the dialect.
     */
    @Test
    public void inboundPre40FirstMessagesRecordTheDialect() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        InetAddressAndPort flagged = withDefaultPort("127.0.0.81");
        InetAddressAndPort requesting12 = withDefaultPort("127.0.0.82");
        InetAddressAndPort plain = withDefaultPort("127.0.0.83");
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            pre40HandshakeFrom(endpoint, DseFixtures.handshakes(DseVersion.DSE_6_9_26).get(0).msg1, flagged);
            pre40HandshakeFrom(endpoint, plainFirstMessage(VERSION_40), requesting12);
            pre40HandshakeFrom(endpoint, plainFirstMessage(DseCompat.DSE_DIALECT), plain);
            for (InetAddressAndPort peer : new InetAddressAndPort[]{ flagged, requesting12, plain })
                assertThat(MessagingService.instance().versions.getRaw(peer)).as(peer.toString())
                                                                             .isEqualTo(DseCompat.DSE_DIALECT);
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
            for (InetAddressAndPort peer : new InetAddressAndPort[]{ flagged, requesting12, plain })
                MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * What DSE 6.8.65 does: its flagged first message, our answer 11, and the socket closed without a third message;
     * then a new socket with a plain first message at 11, which completes at the dialect. The DSE version it announced
     * is kept for the address it came from, not for another one.
     */
    @Test
    public void dseNodeReconnectingAt11IsRecordedAtTheDialect() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        InetAddressAndPort dseNode = withDefaultPort("127.0.0.84");
        InetAddressAndPort hcd = withDefaultPort("127.0.0.85");
        try
        {
            // both gossip the version of a node of this software: only the announcement lowers one to the dialect
            for (InetAddressAndPort peer : List.of(dseNode, hcd))
            {
                Gossiper.instance.initializeNodeUnsafe(peer, UUID.randomUUID(), VERSION_40, 1);
                MessagingService.instance().versions.set(peer, current_version);
            }
            InetAddressAndPort endpoint = bindAddress(inbound);
            flaggedFirstMessageAbandoned(endpoint, dseNode);
            pre40HandshakeFrom(endpoint, plainFirstMessage(DseCompat.DSE_DIALECT), hcd);
            assertThat(AnnouncedDsePeers.version(hcd)).isEqualTo(-1);
            assertThat(MessagingService.instance().versions.getRaw(hcd)).isEqualTo(current_version);
            pre40HandshakeFrom(endpoint, plainFirstMessage(DseCompat.DSE_DIALECT), dseNode);
            assertThat(MessagingService.instance().versions.getRaw(dseNode)).isEqualTo(DseCompat.DSE_DIALECT);
            assertThat(AnnouncedDsePeers.version(dseNode))
            .isEqualTo(DseVersion.DSE_6_8_65.relativeMessagingVersion << 8);
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
            AnnouncedDsePeers.forgetAll();
            MessagingService.instance().versions.reset(dseNode);
            MessagingService.instance().versions.reset(hcd);
            annulEndpoints(dseNode, hcd);
        }
    }

    /** Removes the gossip states of {@code endpoints}, on the gossip stage as the gossiper requires. */
    private static void annulEndpoints(InetAddressAndPort... endpoints)
    {
        Gossiper.runInGossipStageBlocking(() -> {
            for (InetAddressAndPort endpoint : endpoints)
                Gossiper.instance.unsafeAnnulEndpoint(endpoint);
        });
    }

    /**
     * DSE 6.8.65 connecting from an address other than the broadcast address its third message names, as with
     * Ec2MultiRegionSnitch within a region: the DSE version it announced moves to the named peer.
     */
    @Test
    public void dseNodeReconnectingAt11FromAnotherAddressKeepsItsAnnouncementUnderItsBroadcastAddress()
    throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        InetAddressAndPort source = withDefaultPort("127.0.0.87");
        InetAddressAndPort dseNode = withDefaultPort("127.0.0.88");
        try
        {
            // its stale gossip state is that of a node of this software: only the moved announcement lowers it
            Gossiper.instance.initializeNodeUnsafe(dseNode, UUID.randomUUID(), VERSION_40, 1);
            MessagingService.instance().versions.set(dseNode, current_version);
            InetAddressAndPort endpoint = bindAddress(inbound);
            flaggedFirstMessageAbandoned(endpoint, source);
            pre40HandshakeFrom(endpoint, plainFirstMessage(DseCompat.DSE_DIALECT), source, dseNode);
            assertThat(MessagingService.instance().versions.getRaw(dseNode)).isEqualTo(DseCompat.DSE_DIALECT);
            assertThat(AnnouncedDsePeers.version(dseNode))
            .isEqualTo(DseVersion.DSE_6_8_65.relativeMessagingVersion << 8);
            assertThat(AnnouncedDsePeers.version(source)).isEqualTo(-1);
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
            AnnouncedDsePeers.forgetAll();
            MessagingService.instance().versions.reset(dseNode);
            annulEndpoints(dseNode);
        }
    }

    /**
     * The DSE announcement of a DSE-flagged first message is recorded before it is answered: DSE 6.8.65 reconnects at
     * 11 as soon as it reads the answer.
     */
    @Test
    public void announcementIsRecordedBeforeItIsAnswered() throws Throwable
    {
        dse6();
        InboundSockets inbound = openInbound();
        InetAddressAndPort dseNode = withDefaultPort("127.0.0.86");
        Injection whenAnswered = Injections.newCustom("announced_version_when_pre40_first_message_answered")
                                           .add(InvokePointBuilder.newInvokePoint()
                                                                  .onClass(InboundConnectionInitiator.class, "Handler")
                                                                  .onMethod("initiatePre40")
                                                                  .atInvoke("AsyncChannelPromise.writeAndFlush"))
                                           .add(ActionBuilder.newActionBuilder().actions()
                                                             .doAction(Expression.expr(DseHandshakeTest.class.getName())
                                                                                 .method(RECORD_WHEN_ANSWERED)
                                                                                 .args(Expression.arg(1))))
                                           .build();
        announcedVersionWhenAnswered.set(Integer.MIN_VALUE);
        try
        {
            Injections.inject(whenAnswered);
            flaggedFirstMessageAbandoned(bindAddress(inbound), dseNode);
            assertThat(announcedVersionWhenAnswered.get())
            .isEqualTo(DseVersion.DSE_6_8_65.relativeMessagingVersion << 8);
        }
        finally
        {
            Injections.deleteAll();
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /** Called by the injected rule as the answer to a pre-4.0 first message is written. */
    public static void recordAnnouncedVersionWhenAnswered(ChannelHandlerContext ctx)
    {
        InetSocketAddress remote = (InetSocketAddress) ctx.channel().remoteAddress();
        InetAddressAndPort peer = InetAddressAndPort.getByAddress(remote.getAddress());
        announcedVersionWhenAnswered.set(AnnouncedDsePeers.version(peer));
    }

    /** DSE 6.8.65's flagged first message from {@code source}'s address, our answer 11, and the socket closed. */
    private static void flaggedFirstMessageAbandoned(InetAddressAndPort endpoint,
                                                     InetAddressAndPort source) throws Exception
    {
        try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort(), source.getAddress(), 0))
        {
            socket.setSoTimeout(10_000);
            socket.getOutputStream().write(flaggedMsg1(DseVersion.DSE_6_8_65));
            socket.getOutputStream().flush();
            assertThat(new DataInputStream(socket.getInputStream()).readInt()).isEqualTo(DseCompat.DSE_DIALECT);
        }
    }

    /** A plain pre-4.0 first message at 10, 11 or 12 is answered with 11; with the mode off, 12 gets no answer. */
    @Test
    public void plainFirstMessagesUpTo12AreAnsweredWithTheDialect() throws Exception
    {
        for (int version = VERSION_30; version <= VERSION_40; version++)
        {
            dse6();
            InboundSockets inbound = openInbound();
            try
            {
                InetAddressAndPort endpoint = bindAddress(inbound);
                try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
                {
                    socket.setSoTimeout(10_000);
                    socket.getOutputStream().write(plainFirstMessage(version));
                    socket.getOutputStream().flush();
                    assertThat(new DataInputStream(socket.getInputStream()).readInt()).as("version " + version)
                                                                                      .isEqualTo(DseCompat.DSE_DIALECT);
                }
            }
            finally
            {
                inbound.close().await(1L, TimeUnit.SECONDS);
            }
        }

        none();
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
            {
                socket.setSoTimeout(2_000);
                socket.getOutputStream().write(plainFirstMessage(VERSION_40));
                socket.getOutputStream().flush();
                assertThatThrownBy(() -> socket.getInputStream().read()).isInstanceOf(SocketTimeoutException.class);
            }
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /**
     * Once a draining node sends a DSE version to its DSE peers (DsePeers#sendDseVersionBeforeShutdown), DSE's first
     * message and a plain one at 11 are closed without an answer, and no connection at the dialect is made, so that the
     * DSE peer keeps the DSE version for this node; before, they are answered and made. 4.0-style connections are made
     * either way.
     */
    @Test
    public void noDsePeerTakesTheDialectOnceADrainSendsADseVersion() throws Exception
    {
        dse6();
        byte[] dseFirstMessage = DseFixtures.handshakes(DseVersion.DSE_6_9_26).get(0).msg1;
        InboundSockets inbound = openInbound();
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort dseNode = withDefaultPort("127.0.0.89");
        boolean hadLocalState = Gossiper.instance.getEndpointStateForEndpoint(self) != null;
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            assertConnects(endpoint, DseCompat.DSE_DIALECT);
            assertAnswered(endpoint, dseFirstMessage);
            assertAnswered(endpoint, plainFirstMessage(DseCompat.DSE_DIALECT));

            // the drain sends the DSE version of its live DSE peer, which does not answer
            List<Message<?>> echoes = new CopyOnWriteArrayList<>();
            MessagingService.instance().outboundSink.add((message, to) -> {
                if (message.verb() == Verb.ECHO_REQ)
                    echoes.add(message);
                return false;
            });
            Gossiper.runInGossipStageBlocking(() -> {
                Gossiper.instance.maybeInitializeLocalState(1);
                DseFixtures.gossipDse6Node(dseNode, DseVersion.DSE_6_9_26, 1536);
            });
            try
            {
                assertThat(DsePeers.sendDseVersionBeforeShutdown(1).unanswered).containsExactly(dseNode);
                assertThatThrownBy(() -> connect(endpoint, DseCompat.DSE_DIALECT).get(20, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(ConnectException.class)
                .hasRootCauseMessage("pre-4.0 connection refused while the node drains");
                for (byte[] firstMessage : new byte[][]{ dseFirstMessage, plainFirstMessage(DseCompat.DSE_DIALECT) })
                {
                    try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
                    {
                        socket.setSoTimeout(10_000);
                        socket.getOutputStream().write(firstMessage);
                        socket.getOutputStream().flush();
                        assertThat(socket.getInputStream().read()).as("closed without a second message").isEqualTo(-1);
                    }
                }
                assertConnects(endpoint, current_version);
            }
            finally
            {
                MessagingService.instance().outboundSink.clear();
                // the unanswered ECHO_REQ would expire during later tests
                for (Message<?> echo : echoes)
                    MessagingService.instance().callbacks.remove(echo.id(), dseNode);
                // the drain left this node refusing pre-4.0 handshakes, as a drained node does, and gossiping 1536
                DsePeers.unsafeSetRefusingPre40Handshakes(false);
                annulEndpoints(dseNode);
                if (hadLocalState)
                    Gossiper.instance.addLocalApplicationState(ApplicationState.NET_VERSION,
                                                               StorageService.instance.valueFactory.networkVersion());
                else
                    annulEndpoints(self);
            }
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    private static void assertConnects(InetAddressAndPort endpoint, int requestMessagingVersion) throws Exception
    {
        Result<MessagingSuccess> made = connect(endpoint, requestMessagingVersion).get(20, TimeUnit.SECONDS);
        assertThat(made.outcome).isEqualTo(Result.Outcome.SUCCESS);
        made.success().channel.close();
    }

    /** {@code firstMessage} is answered with the dialect. */
    private static void assertAnswered(InetAddressAndPort endpoint, byte[] firstMessage) throws IOException
    {
        try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
        {
            socket.setSoTimeout(10_000);
            socket.getOutputStream().write(firstMessage);
            socket.getOutputStream().flush();
            assertThat(new DataInputStream(socket.getInputStream()).readInt()).isEqualTo(DseCompat.DSE_DIALECT);
        }
    }

    /**
     * A third message at any version other than the one we answered (11) closes the connection; the peer is not
     * recorded.
     */
    @Test
    public void thirdMessageAtAnotherVersionIsRefused() throws Exception
    {
        dse6();
        InetAddressAndPort dsePeer = withDefaultPort("127.0.0.78");
        Handshake captured = DseFixtures.handshakes(DseVersion.DSE_6_9_26).get(0);
        for (int confirmed : new int[]{ VERSION_30, DSE_697_HANDSHAKE_VERSION })
        {
            InboundSockets inbound = openInbound();
            try
            {
                InetAddressAndPort endpoint = bindAddress(inbound);
                try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
                {
                    socket.setSoTimeout(10_000);
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    socket.getOutputStream().write(captured.msg1);
                    socket.getOutputStream().flush();
                    assertThat(in.readInt()).isEqualTo(DseCompat.DSE_DIALECT);
                    socket.getOutputStream().write(bytes(new ConfirmOutboundPre40(confirmed, dsePeer).encode()));
                    socket.getOutputStream().flush();
                    assertThat(in.read()).as("closed after a third message at " + confirmed).isEqualTo(-1);
                }
                assertThat(MessagingService.instance().versions.knows(dsePeer)).isFalse();
            }
            finally
            {
                MessagingService.instance().versions.reset(dsePeer);
                inbound.close().await(1L, TimeUnit.SECONDS);
            }
        }
    }

    /** A pre-4.0 first message below 3.0 is closed without an answer, as DSE itself does. */
    @Test
    public void obsoleteVersionIsClosedWithoutAnAnswer() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            Initiate obsolete = new Initiate(VERSION_30 - 1, null, SMALL_MESSAGES, Framing.UNPROTECTED, null);
            try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
            {
                socket.setSoTimeout(10_000);
                socket.getOutputStream().write(bytes(obsolete.encode()));
                socket.getOutputStream().flush();
                assertThat(socket.getInputStream().read()).as("closed without a second message").isEqualTo(-1);
            }
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /**
     * The same first message with the mode off gets no answer at all: the inbound handler keeps waiting for a 4.0-style
     * message that never decodes, even once DSE's third message follows, until the handshake timeout closes the socket
     * (60 seconds here, not waited for); the peer is never recorded.
     */
    @Test
    public void dseNodeIsRefusedWithTheModeOff() throws Exception
    {
        none();
        InboundSockets inbound = openInbound();
        InetAddressAndPort dsePeer = withDefaultPort("127.0.0.79");
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            Handshake captured = DseFixtures.handshakes(DseVersion.DSE_6_9_26).get(0);
            try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
            {
                socket.setSoTimeout(2_000);
                socket.getOutputStream().write(captured.msg1);
                socket.getOutputStream().flush();
                assertThatThrownBy(() -> socket.getInputStream().read()).as("no second message, socket still open")
                                                                        .isInstanceOf(SocketTimeoutException.class);
                // DSE's third message at 11
                socket.getOutputStream().write(new byte[]{ 0, 0, 0, 11, 4, 127, 0, 0, 79 });
                socket.getOutputStream().flush();
                assertThatThrownBy(() -> socket.getInputStream().read()).as("still silent after a third message")
                                                                        .isInstanceOf(SocketTimeoutException.class);
                assertThat(MessagingService.instance().versions.knows(dsePeer)).isFalse();
            }
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /**
     * We connect to a peer we know speaks the dialect: pre-4.0 first message, 4-byte answer, third message, success at
     * 11.
     */
    @Test
    public void weConnectToADseNodeAtTheDialect() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            Result<MessagingSuccess> result = connect(endpoint, DseCompat.DSE_DIALECT).get(20, TimeUnit.SECONDS);
            assertThat(result.outcome).isEqualTo(Result.Outcome.SUCCESS);
            assertThat(result.success().messagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
            result.success().channel.close();
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /** The 4.0-style handshake between two nodes of this software is unchanged by the mode. */
    @Test
    public void fortyStyleHandshakeUnchangedInDse6Mode() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            Result<MessagingSuccess> result = connect(endpoint, current_version).get(20, TimeUnit.SECONDS);
            assertThat(result.outcome).isEqualTo(Result.Outcome.SUCCESS);
            assertThat(result.success().messagingVersion).isEqualTo(current_version);
            result.success().channel.close();
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    @Test
    public void streamingFromADsePeerIsRefused() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            // pre-4.0 first messages with the streaming bit (bit 3) set: plain at 11, and DSE's own
            byte[] plain = bytes(new Initiate(DseCompat.DSE_DIALECT, null, ConnectionType.STREAMING,
                                              Framing.UNPROTECTED, null).encode());
            for (byte[] streaming : new byte[][]{ plain, DSE_FLAGGED_STREAMING })
            {
                try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
                {
                    socket.setSoTimeout(10_000);
                    socket.getOutputStream().write(streaming);
                    socket.getOutputStream().flush();
                    assertThat(socket.getInputStream().read()).as("closed without a reply").isEqualTo(-1);
                }
            }
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    // ---- over real sockets, against a fake DSE 6.9.7+ storage port ----

    private static OutboundConnectionSettings settings(InetAddressAndPort endpoint)
    {
        return new OutboundConnectionSettings(endpoint).withFraming(Framing.CRC)
                                                       .withDefaults(ConnectionCategory.MESSAGING);
    }

    /** Connects as {@link OutboundConnection} does, requesting {@code requestMessagingVersion}. */
    private static Future<Result<MessagingSuccess>> connect(InetAddressAndPort endpoint, int requestMessagingVersion)
    {
        EventLoop eventLoop = factory.defaultGroup().next();
        return initiateMessaging(eventLoop, SMALL_MESSAGES, SslFallbackConnectionType.SERVER_CONFIG, settings(endpoint),
                                 requestMessagingVersion, AsyncPromise.withExecutor(eventLoop));
    }

    /**
     * The storage port of a DSE 6.9.7+ node, answering the first message of a non-DSE peer as {@code handleStart}
     * does: the version byte (bits 8-15 of the flags) below 10 is closed without an answer, 10 to 12 are
     * echoed, anything higher is overridden with DSE's own version (1536), and so is another DSE node's first message.
     * A pre-4.0 first message answered with its own version, or with a DSE version that maps to it (a fixed answer: DSE
     * 6.8.65 answers 1024 to a request at 11), is followed by our third message, which is recorded. DSE
     * reads only the 8 bytes of magic and flags as the first message; here the rest of a 4.0-style one (address and
     * CRC, which DSE would take for a third message) is read too, so the test can assert the whole message.
     * <p>
     * A socket whose handshake completed stays open until {@link #close}, as an established connection to DSE does, and
     * the server socket stops listening once the last connection is accepted. Closing the established socket at once
     * would race with the message the test enqueued: if the socket closed before the message reached it, the
     * connection would reconnect into a server socket that still listens but accepts no more (the TCP connection
     * completes in its backlog), and that handshake would wait for an answer that never comes, longer than the test's
     * 30 s wait for {@code OutboundConnection.close}.
     */
    private static final class FakeDse implements AutoCloseable
    {
        final ServerSocket server;
        final Integer fixedAnswer;
        final List<byte[]> firstMessages = new CopyOnWriteArrayList<>();
        final List<Integer> answers = new CopyOnWriteArrayList<>();
        final List<byte[]> thirdMessages = new CopyOnWriteArrayList<>();
        /** The sockets whose handshake completed, closed by {@link #close}. */
        final List<Socket> established = new CopyOnWriteArrayList<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread thread;
        /** Run once the first connection's first message is read, before it is answered; null for nothing. */
        volatile Runnable beforeFirstAnswer;
        /** Run before every answer, after {@link #beforeFirstAnswer}; null for nothing. */
        volatile Runnable beforeEachAnswer;
        /** When each answer was written, in {@code nanoTime}. */
        final List<Long> answeredAtNanos = new CopyOnWriteArrayList<>();
        /**
         * Set by {@link #close} before it closes the server socket: any exception the thread raises from then on (the
         * accept that closing ends, a read reaching its timeout) is not recorded; {@code close} reports a thread that
         * did not stop instead.
         */
        volatile boolean closed;

        FakeDse(int connections) throws IOException
        {
            this(connections, null);
        }

        /**
         * @param fixedAnswer the 4-byte second message to send whatever the first one says, or null for DSE's own
         * answers
         */
        FakeDse(int connections, Integer fixedAnswer) throws IOException
        {
            this.server = new ServerSocket(0, connections, InetAddressAndPort.getByName("127.0.0.1").getAddress());
            this.fixedAnswer = fixedAnswer;
            this.thread = new Thread(() -> {
                try
                {
                    for (int i = 0; i < connections; i++)
                    {
                        Socket socket = server.accept();
                        boolean served = false;
                        boolean kept = false;
                        try
                        {
                            if (i == connections - 1)
                                server.close();
                            kept = serve(socket);
                            served = true;
                        }
                        finally
                        {
                            if (kept)
                                established.add(socket);
                            else
                                closeUnkept(socket, served);
                        }
                    }
                }
                catch (Throwable t)
                {
                    if (!closed)
                        failure.compareAndSet(null, t);
                }
            }, "fake-dse");
            thread.start();
        }

        InetAddressAndPort endpoint()
        {
            return InetAddressAndPort.getByAddressOverrideDefaults(server.getInetAddress(), server.getLocalPort());
        }

        /**
         * Closes a socket that is not kept. A failure to close is recorded when the socket was served, and ignored when
         * serving it failed, so that it never hides that failure.
         */
        private void closeUnkept(Socket socket, boolean served)
        {
            try
            {
                socket.close();
            }
            catch (IOException e)
            {
                if (served)
                    failure.compareAndSet(null, e);
            }
        }

        static int dseAnswer(int flags)
        {
            int requested = (flags >>> 8) & 0xFF;
            int min = (flags >>> 16) & 0xFF;
            if (requested == DseCompat.DSE_VERSION_BYTE && min == 0)
                return DSE_697_HANDSHAKE_VERSION;  // another DSE node: dse(relative), answered with the local version
            if (requested < VERSION_30)
                return -1;                          // MessagingVersion.from(oss(n)) is null: close without msg2
            if (requested <= VERSION_40)
                return requested;                   // oss(10), oss(11), oss(12): exact match, echoed
            return DSE_697_HANDSHAKE_VERSION;       // oss(13..254): no exact match, overridden with the local version
        }

        /** @return whether the handshake completed, so that the socket stays open as an established connection */
        private boolean serve(Socket socket) throws IOException
        {
            socket.setSoTimeout(10_000);
            DataInputStream in = new DataInputStream(socket.getInputStream());
            ByteArrayOutputStream first = new ByteArrayOutputStream();
            byte[] head = new byte[8];
            in.readFully(head);
            first.write(head);
            int flags = ByteBuffer.wrap(head, 4, 4).getInt();
            boolean fortyStyle = (flags >>> 16) != 0;
            if (fortyStyle)
            {
                int size = in.readUnsignedByte();
                byte[] rest = new byte[size + 4];
                in.readFully(rest);
                first.write(size);
                first.write(rest);
            }
            firstMessages.add(first.toByteArray());

            int answer = fixedAnswer != null ? fixedAnswer : dseAnswer(flags);
            Runnable hook = beforeFirstAnswer;
            if (hook != null && firstMessages.size() == 1)
                hook.run();
            Runnable eachHook = beforeEachAnswer;
            if (eachHook != null)
                eachHook.run();
            answers.add(answer);
            if (answer < 0)
                return false;
            new DataOutputStream(socket.getOutputStream()).writeInt(answer);
            socket.getOutputStream().flush();
            answeredAtNanos.add(System.nanoTime());

            if (fortyStyle)
                return false; // DSE reads our address and CRC as a third message, fails and closes

            int requested = (flags >>> 8) & 0xFF;
            // the rule of DseCompat.isDseHandshakeVersion written out on purpose: a wrong production rule fails the
            // tests
            if (answer == requested
                || (requested == DseCompat.DSE_DIALECT && answer >= 256 && answer <= 255 << 8 && (answer & 0xFF) == 0))
            {
                // the requested version, or at the dialect a DSE version (relative << 8, relative 1 to 255), is
                // followed by our third message: version and address in the 3.0 layout
                byte[] version = new byte[4];
                in.readFully(version);
                int size = in.readUnsignedByte();
                byte[] address = new byte[size];
                in.readFully(address);
                thirdMessages.add(concat(concat(version, new byte[]{ (byte) size }), address));
                return true;
            }
            else
            {
                // wait for the client to give up on this socket
                try
                {
                    while (in.read() >= 0) {}
                }
                catch (SocketTimeoutException | EOFException ignore)
                {
                }
                return false;
            }
        }

        @Override
        public void close() throws Exception
        {
            thread.join(15_000);
            // read before the server socket is closed, which would end an accept still waiting for a connection
            boolean stopped = !thread.isAlive();
            closed = true;
            server.close();
            // a thread still serving may add a socket after the loop below, closed by nobody: a second join narrows
            // that window, and the assertion fails the test anyway
            if (!stopped)
                thread.join(15_000);
            for (Socket socket : established)
            {
                try
                {
                    socket.close();
                }
                catch (IOException e)
                {
                    failure.compareAndSet(null, e);
                }
            }
            assertThat(stopped).as("the fake DSE node served its connections within 15 s").isTrue();
            assertThat(failure.get()).isNull();
        }
    }

    /**
     * Our 4.0-style first message to a DSE node we do not know: the legacy byte carries the current version, which DSE
     * overrides with its own (1536), and we retry at the dialect; the retry is then answered by an echo of 11 and our
     * third message completes the handshake.
     */
    @Test
    public void dseAnswerToOur40StyleMessageMakesUsRetryThenConnectAtTheDialect() throws Exception
    {
        dse6();
        try (FakeDse dse = new FakeDse(2))
        {
            OutboundConnectionSettings settings = settings(dse.endpoint());
            // an unknown peer: OutboundConnection requests the current version (EndpointMessagingVersions.get)
            Result<MessagingSuccess> first = connect(dse.endpoint(), current_version).get(20, TimeUnit.SECONDS);
            assertThat(first.outcome).isEqualTo(Result.Outcome.RETRY);
            assertThat(first.retry().withMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);

            byte[] sent = dse.firstMessages.get(0);
            assertThat(sent).containsExactly(expected40StyleInitiate(CURRENT_FLAGS, settings.from));
            assertThat(sent[6] & 0xFF).as("the version byte DSE decodes").isEqualTo(current_version);
            assertThat(dse.answers.get(0)).isEqualTo(DSE_697_HANDSHAKE_VERSION);

            // the reconnection OutboundConnection makes with the version the retry carries
            Result<MessagingSuccess> second = connect(dse.endpoint(),
                                                      first.retry().withMessagingVersion).get(20, TimeUnit.SECONDS);
            assertThat(second.outcome).isEqualTo(Result.Outcome.SUCCESS);
            assertThat(second.success().messagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
            assertThat(dse.firstMessages.get(1)).containsExactly(0xCA, 0x55, 0x2D, 0xFA, 0x00, 0x00, 0x0B,
                                                                 SMALL_CRC_FLAGS);
            assertThat(dse.answers.get(1)).isEqualTo(DseCompat.DSE_DIALECT);
            second.success().channel.close();
            dse.thread.join(10_000);
            byte[] address = settings.from.getAddress().getAddress();
            assertThat(dse.thirdMessages).hasSize(1);
            assertThat(dse.thirdMessages.get(0)).containsExactly(concat(new byte[]{ 0, 0, 0, 11, 4 }, address));
        }
    }

    /**
     * A pre-4.0 peer that answers our 4.0-style first message with 11 (HCD 1.2 at the dialect) is retried at the
     * dialect like DSE; so is a peer answering 256 or more with a value that is not a DSE version
     * ({@code relative << 8}).
     */
    @Test
    public void pre40AnswerWithoutADseVersionIsRetriedAtTheDialect() throws Exception
    {
        dse6();
        for (int answer : new int[]{ DseCompat.DSE_DIALECT, 300, 1025 })
        {
            try (FakeDse peer = new FakeDse(1, answer))
            {
                Result<MessagingSuccess> result = connect(peer.endpoint(), current_version).get(20, TimeUnit.SECONDS);
                assertThat(result.outcome).as("answer " + answer).isEqualTo(Result.Outcome.RETRY);
                assertThat(result.retry().withMessagingVersion).as("answer " + answer).isEqualTo(DseCompat.DSE_DIALECT);
            }
        }
    }

    /**
     * A peer stored at 12 in DSE_6 mode: the legacy byte is raised to 13, which DSE overrides with 1536, never echoes.
     */
    @Test
    public void legacyByteIsNever12InDse6Mode() throws Exception
    {
        dse6();
        try (FakeDse dse = new FakeDse(1))
        {
            OutboundConnectionSettings settings = settings(dse.endpoint());
            Result<MessagingSuccess> result = connect(dse.endpoint(), VERSION_40).get(20, TimeUnit.SECONDS);
            assertThat(result.outcome).isEqualTo(Result.Outcome.RETRY);
            assertThat(result.retry().withMessagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
            int version50 = MessagingService.VERSION_50;
            int version50Flags = SMALL_CRC_FLAGS | version50 << 8 | VERSION_40 << 16 | current_version << 24;
            assertThat(dse.firstMessages.get(0))
            .containsExactly(expected40StyleInitiate(version50Flags, settings.from));
            assertThat(dse.answers.get(0)).isEqualTo(DSE_697_HANDSHAKE_VERSION);
        }
    }

    /**
     * A pre-4.0 first message answered with another version is final: incompatible, never a retry, reported with the
     * version the peer sent. That includes a DSE version answering a request at 10, since it maps to the dialect (11),
     * and an answer to a request at 11 of 256 or more that is not a DSE version ({@code relative << 8}, relative 1 to
     * 255).
     */
    @Test
    public void pre40RequestAnsweredWithAnotherVersionIsIncompatible() throws Exception
    {
        dse6();
        int[][] requestedAndAnswer = { { DseCompat.DSE_DIALECT, VERSION_30 },
                                       { DseCompat.DSE_DIALECT, VERSION_40 },
                                       { VERSION_30, DseCompat.DSE_681_VERSION },
                                       { DseCompat.DSE_DIALECT, 300 },
                                       { DseCompat.DSE_DIALECT, 1025 },
                                       { DseCompat.DSE_DIALECT, 0x10000 },
                                       { DseCompat.DSE_DIALECT, Integer.MAX_VALUE },
                                       { DseCompat.DSE_DIALECT, 255 },
                                       { DseCompat.DSE_DIALECT, 0 } };
        for (int[] pair : requestedAndAnswer)
        {
            int requested = pair[0];
            int answer = pair[1];
            try (FakeDse dse = new FakeDse(1, answer))
            {
                Result<MessagingSuccess> result = connect(dse.endpoint(), requested).get(20, TimeUnit.SECONDS);
                String what = "requested " + requested + ", answer " + answer;
                assertThat(result.outcome).as(what).isEqualTo(Result.Outcome.INCOMPATIBLE);
                assertThat(result.incompatible().maxMessagingVersion).as(what).isEqualTo(answer);
                assertThat(dse.firstMessages.get(0)).as(what).containsExactly(0xCA, 0x55, 0x2D, 0xFA, 0x00, 0x00,
                                                                              requested, SMALL_CRC_FLAGS);
                assertThat(dse.thirdMessages).as(what).isEmpty();
            }
        }
    }

    /**
     * A DSE version answering our pre-4.0 first message at the dialect is accepted, and our third message completes the
     * handshake at the dialect: DSE 6.8.65 answers its own version (1024) there instead of echoing 11 (observed with
     * DSE 6.8.65); any other DSE version (relative 1 to 255) is accepted as well.
     */
    @Test
    public void dseVersionAnsweringOurPre40MessageIsAccepted() throws Exception
    {
        dse6();
        for (int answer : new int[]{ DseCompat.DSE_681_VERSION, DSE_697_HANDSHAKE_VERSION, DseCompat.DSE_60_VERSION,
                                    0xFF00 })
        {
            try (FakeDse dse = new FakeDse(1, answer))
            {
                OutboundConnectionSettings settings = settings(dse.endpoint());
                Result<MessagingSuccess> result = connect(dse.endpoint(), DseCompat.DSE_DIALECT)
                                                  .get(20, TimeUnit.SECONDS);
                String what = "answer " + answer;
                assertThat(result.outcome).as(what).isEqualTo(Result.Outcome.SUCCESS);
                assertThat(result.success().messagingVersion).as(what).isEqualTo(DseCompat.DSE_DIALECT);
                assertThat(dse.firstMessages.get(0)).as(what).containsExactly(0xCA, 0x55, 0x2D, 0xFA, 0x00, 0x00, 0x0B,
                                                                              SMALL_CRC_FLAGS);
                result.success().channel.close();
                dse.thread.join(10_000);
                byte[] address = settings.from.getAddress().getAddress();
                assertThat(dse.thirdMessages).as(what).hasSize(1);
                assertThat(dse.thirdMessages.get(0)).as(what)
                                                    .containsExactly(concat(new byte[]{ 0, 0, 0, 11, 4 }, address));
            }
        }
    }

    /**
     * With the mode off our first message is the 4.0-style one with acceptVersions.min (12) in the legacy byte, as
     * before, even for a peer stored at 11; DSE echoes 12 (as the source of DSE 6.9 has it), which a 4.0 reader takes
     * for the start of a 12-byte Accept, and the handshake fails once DSE closes the socket.
     */
    @Test
    public void dseAnswerIsAFailureWithTheModeOff() throws Exception
    {
        none();
        for (int requested : new int[]{ current_version, DseCompat.DSE_DIALECT })
        {
            try (FakeDse dse = new FakeDse(1))
            {
                OutboundConnectionSettings settings = settings(dse.endpoint());
                Future<Result<MessagingSuccess>> future = connect(dse.endpoint(), requested);
                // 4 bytes of 12 are not an Accept: the handshake fails when DSE closes the socket
                assertThatThrownBy(() -> future.get(20, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ClosedChannelException.class);
                assertThat(dse.firstMessages.get(0))
                .containsExactly(expected40StyleInitiate(VERSION_40_FLAGS, settings.from));
                assertThat(dse.answers.get(0)).isEqualTo(VERSION_40);
            }
        }
    }

    // ---- the first message OutboundConnection sends, known and unknown peers ----

    private static OutboundConnection outbound(InetAddressAndPort endpoint)
    {
        return outbound(endpoint, SMALL_MESSAGES);
    }

    private static OutboundConnection outbound(InetAddressAndPort endpoint, ConnectionType type)
    {
        OutboundConnectionSettings template = new OutboundConnectionSettings(endpoint)
                                              .withFraming(Framing.CRC)
                                              .withDefaultReserveLimits()
                                              .withSocketFactory(factory)
                                              .withDefaults(ConnectionCategory.MESSAGING);
        ResourceLimits.Concurrent endpointReserve =
            new ResourceLimits.Concurrent(template.applicationSendQueueReserveEndpointCapacityInBytes);
        ResourceLimits.EndpointAndGlobal reserve =
            new ResourceLimits.EndpointAndGlobal(endpointReserve,
                                                 template.applicationSendQueueReserveGlobalCapacityInBytes);
        return new OutboundConnection(type, template, reserve);
    }

    /**
     * A peer known at the dialect (as a peer stored with a DSE 6 release is seeded) gets as first message the 8-byte
     * pre-4.0 one at 11, laid out as DSE's own first message (same magic, same length, the version where DSE puts
     * 0xFF), so that DSE never sees the 19-byte 4.0-style probe it would read the rest of as a third message. DSE
     * 6.9.26 echoes 11; DSE 6.8.65 answers with its own version instead (observed with DSE 6.8.65; the value is the
     * 4-byte answer of its captured handshake with another DSE node, 1024, its answer to our message at 11 being known
     * from the upgraded node's log, not from a capture). Either way the connection is established at the dialect on
     * that first socket, with no retry and no refusal.
     */
    @Test
    public void knownDsePeerIsFirstSentThePre40MessageNeverTheProbe() throws Exception
    {
        dse6();
        for (DseVersion version : DseVersion.values())
        {
            Handshake captured = DseFixtures.handshakes(version).get(0);
            int ownVersion = ByteBuffer.wrap(captured.msg2).getInt();
            assertThat(ownVersion).as(version + ": the captured answer")
                                  .isEqualTo(version.relativeMessagingVersion << 8);
            // DSE 6.8.65 answers with its own version, DSE 6.9.26 echoes (null: the fake's own answer, the echo)
            Integer fixedAnswer = version == DseVersion.DSE_6_8_65 ? Integer.valueOf(ownVersion) : null;
            int expectedAnswer = fixedAnswer != null ? fixedAnswer : DseCompat.DSE_DIALECT;
            try (FakeDse dse = new FakeDse(1, fixedAnswer))
            {
                InetAddressAndPort endpoint = dse.endpoint();
                assertThat(MessagingService.instance().versions.assume(endpoint, DseCompat.DSE_DIALECT)).isTrue();
                OutboundConnection outbound = outbound(endpoint);
                try
                {
                    outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
                    dse.thread.join(20_000);
                    assertThat(dse.firstMessages).as(version + ": a single connection").hasSize(1);
                    byte[] sent = dse.firstMessages.get(0);
                    assertThat(sent).containsExactly(0xCA, 0x55, 0x2D, 0xFA, 0x00, 0x00, 0x0B, SMALL_CRC_FLAGS);
                    assertThat(sent).as(version + ": the length of DSE's own first message")
                                    .hasSameSizeAs(captured.msg1);
                    assertThat(Arrays.copyOf(sent, 4)).as(version + ": the magic")
                                                      .containsExactly(Arrays.copyOf(captured.msg1, 4));
                    assertThat(captured.msg1[6] & 0xFF).as(version + ": where DSE puts 0xFF")
                                                       .isEqualTo(DseCompat.DSE_VERSION_BYTE);
                    assertThat(sent[6] & 0xFF).isEqualTo(DseCompat.DSE_DIALECT);
                    assertThat(dse.answers).as(version + ": the answer").containsExactly(expectedAnswer);
                    // our third message: version and address, laid out as the start of DSE's own (4-byte version,
                    // address size, address)
                    byte[] address = outbound.settings().from.getAddress().getAddress();
                    assertThat(dse.thirdMessages).hasSize(1);
                    assertThat(dse.thirdMessages.get(0)).containsExactly(concat(new byte[]{ 0, 0, 0, 11, 4 }, address));
                    assertThat(captured.msg3[4]).as(version + ": address size in DSE's third message")
                                                .isEqualTo((byte) address.length);
                    // our third message is flushed before the event loop completes the connection: the count may lag
                    Util.spinAssertEquals(1L, outbound::successfulConnections, 10);
                    assertThat(outbound.connectionAttempts()).as(version + ": no retry").isEqualTo(1);
                    assertThat(outbound.messagingVersion()).isEqualTo(DseCompat.DSE_DIALECT);
                }
                finally
                {
                    outbound.close(false).get(30, TimeUnit.SECONDS);
                    MessagingService.instance().versions.reset(endpoint);
                }
            }
        }
    }

    /**
     * A peer the node knows nothing of, or knows at 4.0 or later, still gets the 4.0-style probe (as observed with DSE
     * 6.8.65): DSE overrides the version with its own and the connection retries with the pre-4.0 first message. At the
     * level of OutboundConnection, the answer in the dialect is also recorded by the node (a node rolled back to DSE,
     * whose stale version was 4.0 or later), so that no later attempt corrects itself back to the probe: exactly two
     * attempts, one connection.
     */
    @Test
    public void unknownOrStalePeerIsProbedOnceThenRecordedAtTheDialect() throws Exception
    {
        dse6();
        for (boolean stale : new boolean[]{ false, true })
        {
            try (FakeDse dse = new FakeDse(2))
            {
                InetAddressAndPort endpoint = dse.endpoint();
                if (stale)
                    MessagingService.instance().versions.set(endpoint, current_version);
                OutboundConnection outbound = outbound(endpoint);
                try
                {
                    outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
                    dse.thread.join(20_000);
                    assertThat(dse.firstMessages).as("stale " + stale).hasSize(2);
                    assertThat(dse.firstMessages.get(0))
                    .hasSize(19)
                    .containsExactly(expected40StyleInitiate(CURRENT_FLAGS, outbound.settings().from));
                    assertThat(dse.firstMessages.get(1)).containsExactly(0xCA, 0x55, 0x2D, 0xFA, 0x00, 0x00, 0x0B,
                                                                         SMALL_CRC_FLAGS);
                    assertThat(dse.answers).containsExactly(DSE_697_HANDSHAKE_VERSION, DseCompat.DSE_DIALECT);
                    Util.spinAssertEquals(1L, outbound::successfulConnections, 10);
                    assertThat(outbound.connectionAttempts()).isEqualTo(2);
                    assertThat(MessagingService.instance().versions.getRaw(endpoint)).isEqualTo(DseCompat.DSE_DIALECT);
                }
                finally
                {
                    outbound.close(false).get(30, TimeUnit.SECONDS);
                    MessagingService.instance().versions.reset(endpoint);
                }
            }
        }
    }

    /**
     * The peer's version rises to 4.0 or later while a connection is being made in the dialect (the interrupt of the
     * raise reaches only established connections): the connection completed in the dialect is dropped and made again
     * with the 4.0-style handshake. Here the peer is a node rolled back to DSE after all, which answers the probe with
     * its own version: it is then recorded at the dialect and the third connection, in the dialect, is kept. Three
     * attempts, no loop.
     */
    @Test
    public void aConnectionMadeInTheDialectAfterTheVersionRoseIsMadeAgain() throws Exception
    {
        dse6();
        try (FakeDse dse = new FakeDse(3))
        {
            InetAddressAndPort endpoint = dse.endpoint();
            assertThat(MessagingService.instance().versions.assume(endpoint, DseCompat.DSE_DIALECT)).isTrue();
            // the version rises (gossip, or a 4.0-style handshake) while the first connection is being made
            dse.beforeFirstAnswer = () -> MessagingService.instance().versions.set(endpoint, current_version);
            OutboundConnection outbound = outbound(endpoint);
            try
            {
                outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
                dse.thread.join(20_000);
                byte[] pre40 = { (byte) 0xCA, 0x55, 0x2D, (byte) 0xFA, 0x00, 0x00, 0x0B, SMALL_CRC_FLAGS };
                assertThat(dse.firstMessages).hasSize(3);
                assertThat(dse.firstMessages.get(0)).containsExactly(pre40);
                // the copy corrected to the node's version: the probe carries the current version in the legacy byte
                assertThat(dse.firstMessages.get(1))
                .containsExactly(expected40StyleInitiate(CURRENT_FLAGS, outbound.settings().from));
                assertThat(dse.firstMessages.get(2)).containsExactly(pre40);
                assertThat(dse.answers).containsExactly(DseCompat.DSE_DIALECT, DSE_697_HANDSHAKE_VERSION,
                                                        DseCompat.DSE_DIALECT);
                Util.spinAssertEquals(1L, outbound::successfulConnections, 10);
                assertThat(outbound.connectionAttempts()).isEqualTo(3);
                assertThat(outbound.messagingVersion()).isEqualTo(DseCompat.DSE_DIALECT);
                assertThat(MessagingService.instance().versions.getRaw(endpoint)).isEqualTo(DseCompat.DSE_DIALECT);
            }
            finally
            {
                outbound.close(false).get(30, TimeUnit.SECONDS);
                MessagingService.instance().versions.reset(endpoint);
            }
        }
    }

    /**
     * The peer's version keeps rising to 4.0 or later before each answer, while the peer answers the probe in the
     * dialect (its version going back and forth): the first connection completed in a superseded dialect is made again
     * at once, the second one only after the delay of a failed attempt, so that the connection cannot spin.
     */
    @Test
    public void aConnectionSupersededTwiceIsMadeAgainOnlyAfterADelay() throws Exception
    {
        dse6();
        try (FakeDse dse = new FakeDse(3))
        {
            InetAddressAndPort endpoint = dse.endpoint();
            assertThat(MessagingService.instance().versions.assume(endpoint, DseCompat.DSE_DIALECT)).isTrue();
            dse.beforeEachAnswer = () -> MessagingService.instance().versions.set(endpoint, current_version);
            // the delay of a first failed attempt is half the minimum RPC timeout: 100 ms instead of 10 s here
            long readRpcTimeoutBefore = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS);
            DatabaseDescriptor.setReadRpcTimeout(200);
            try
            {
                OutboundConnection outbound = outbound(endpoint);
                try
                {
                    outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
                    dse.thread.join(20_000);
                    // in the dialect (superseded, made again at once), the probe (answered in the dialect), in the
                    // dialect again (superseded a second time)
                    assertThat(dse.answers).containsExactly(DseCompat.DSE_DIALECT, DSE_697_HANDSHAKE_VERSION,
                                                            DseCompat.DSE_DIALECT);
                    Util.spinAssertEquals(4L, outbound::connectionAttempts, 10);
                    long delayMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - dse.answeredAtNanos.get(2));
                    assertThat(delayMillis).as("the fourth attempt waits for the retry delay")
                                           .isGreaterThanOrEqualTo(90);
                    assertThat(outbound.successfulConnections()).isZero();
                }
                finally
                {
                    outbound.close(false).get(30, TimeUnit.SECONDS);
                }
            }
            finally
            {
                DatabaseDescriptor.setReadRpcTimeout(readRpcTimeoutBefore);
                MessagingService.instance().versions.reset(endpoint);
            }
        }
    }

    /** A peer not known at the dialect is connected to with the 4.0-style handshake, at the current version. */
    @Test
    public void upgradedPeerIsConnectedToWithThe40StyleHandshake() throws Exception
    {
        dse6();
        InboundSockets inbound = openInbound();
        InetAddressAndPort endpoint = bindAddress(inbound);
        try
        {
            // the inbound handshakes of other tests record this node's own address, which the inbound sockets bind to
            MessagingService.instance().versions.reset(endpoint);
            assertThat(MessagingService.instance().versions.knows(endpoint)).isFalse();
            OutboundConnection outbound = outbound(endpoint);
            try
            {
                outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
                Util.spinAssertEquals(1L, outbound::successfulConnections, 20);
                assertThat(outbound.messagingVersion()).isEqualTo(current_version);
            }
            finally
            {
                outbound.close(false).get(30, TimeUnit.SECONDS);
            }
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
            MessagingService.instance().versions.reset(endpoint);
        }
    }

    /**
     * Two connection types of a pool to a DSE node this node knows nothing of: the first one probes, DSE answers with
     * its version and the node records the dialect; the second one, whose copy of the versions was
     * taken before, goes straight to the pre-4.0 first message instead of probing DSE a second time.
     */
    @Test
    public void onlyOneConnectionTypeProbesADseNode() throws Exception
    {
        dse6();
        try (FakeDse dse = new FakeDse(3))
        {
            InetAddressAndPort endpoint = dse.endpoint();
            OutboundConnection small = outbound(endpoint);
            OutboundConnection large = outbound(endpoint, ConnectionType.LARGE_MESSAGES);
            try
            {
                small.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
                Util.spinAssertEquals(1L, small::successfulConnections, 20);
                large.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
                dse.thread.join(20_000);
                assertThat(dse.firstMessages).hasSize(3);
                assertThat(dse.firstMessages.get(0)).hasSize(19);
                assertThat(dse.firstMessages.get(1)).hasSize(8);
                byte[] third = dse.firstMessages.get(2);
                assertThat(third).as("the large connection's first message").hasSize(8);
                assertThat(third[6] & 0xFF).isEqualTo(DseCompat.DSE_DIALECT);
                assertThat(dse.answers).containsExactly(DSE_697_HANDSHAKE_VERSION, DseCompat.DSE_DIALECT,
                                                        DseCompat.DSE_DIALECT);
                assertThat(large.connectionAttempts()).isEqualTo(1);
            }
            finally
            {
                small.close(false).get(30, TimeUnit.SECONDS);
                large.close(false).get(30, TimeUnit.SECONDS);
                MessagingService.instance().versions.reset(endpoint);
            }
        }
    }

    // ---- the handshake timeout, on our inbound handler in an embedded channel ----

    /** The remote end of the connection: an arbitrary peer address with an ephemeral source port. */
    private static final InetSocketAddress ABANDONING_PEER = new InetSocketAddress("127.0.0.12", 45265);
    /**
     * DSE's plain pre-4.0 first message once it stored 12 (our gossiped {@code NET_VERSION}) for us: version byte 12.
     */
    private static final byte[] PLAIN_PRE40_AT_12 = plainFirstMessage(DseCompat.NET_VERSION_PUBLISHED);

    /** The settings of our storage port, completed as {@link InboundSockets} does. */
    private static InboundConnectionSettings inboundSettings()
    {
        return new InboundConnectionSettings().withBindAddress(FBUtilities.getLocalAddressAndPort()).withDefaults();
    }

    /**
     * An embedded channel whose ends are socket addresses, as the inbound handler expects: our storage port, the peer.
     */
    private static final class InboundChannel extends EmbeddedChannel
    {
        @Override
        protected SocketAddress localAddress0()
        {
            InetAddressAndPort local = FBUtilities.getLocalAddressAndPort();
            return new InetSocketAddress(local.getAddress(), local.getPort());
        }

        @Override
        protected SocketAddress remoteAddress0()
        {
            return ABANDONING_PEER;
        }
    }

    /** What the inbound handler did with a connection that never completed the handshake. */
    private static final class TimedOut
    {
        final List<byte[]> replies = new ArrayList<>();
        final List<ILoggingEvent> log = new ArrayList<>();
        /** The log lines before the handshake timeout was due. */
        final List<ILoggingEvent> logBeforeTimeout = new ArrayList<>();
        final boolean peerClosed;
        boolean openBeforeTimeout;
        boolean openAfterTimeout;

        TimedOut(boolean peerClosed)
        {
            this.peerClosed = peerClosed;
        }

        List<ILoggingEvent> at(Level level)
        {
            return log.stream().filter(e -> e.getLevel() == level).collect(Collectors.toList());
        }
    }

    /** {@link #timeOutAfter(boolean, byte[]...)} with a peer that keeps the socket open. */
    private static TimedOut timeOutAfter(byte[]... received)
    {
        return timeOutAfter(false, received);
    }

    /**
     * Feeds the given bytes to our inbound handshake handler, closes the channel from the peer's side if asked (as the
     * transport does when the peer closes: the channel becomes inactive and the handlers are removed, the scheduled
     * handshake timeout is kept unless the handler cancels it), then lets the handshake timeout expire and runs it;
     * returns the replies, the log lines of {@link InboundConnectionInitiator} before the timeout was due and in all,
     * and whether the channel was open before and after the timeout.
     */
    private static TimedOut timeOutAfter(boolean peerCloses, byte[]... received)
    {
        Logger initiatorLogger = (Logger) LoggerFactory.getLogger(InboundConnectionInitiator.class);
        Level levelBefore = initiatorLogger.getLevel();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        // only the lines about this channel: the handshake timeouts of the real sockets of other tests may fire
        // meanwhile
        appender.addFilter(new Filter<>()
        {
            @Override
            public FilterReply decide(ILoggingEvent event)
            {
                return event.getFormattedMessage().contains(ABANDONING_PEER.toString()) ? FilterReply.NEUTRAL
                                                                                         : FilterReply.DENY;
            }
        });
        appender.start();
        initiatorLogger.addAppender(appender);
        initiatorLogger.setLevel(Level.DEBUG);
        InboundChannel channel = new InboundChannel();
        TimedOut result = new TimedOut(peerCloses);
        try
        {
            channel.freezeTime();
            channel.pipeline().addLast("handshake", new InboundConnectionInitiator.Handler(inboundSettings()));
            for (byte[] bytes : received)
                channel.writeInbound(Unpooled.wrappedBuffer(bytes));
            ByteBuf reply;
            while ((reply = channel.readOutbound()) != null)
                result.replies.add(bytes(reply)); // bytes() releases the reply
            if (peerCloses)
                // not EmbeddedChannel.close(), which cancels scheduled tasks
                channel.unsafe().close(channel.voidPromise());
            result.openBeforeTimeout = channel.isOpen();
            result.logBeforeTimeout.addAll(appender.list);
            channel.advanceTimeBy(HandshakeProtocol.TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            channel.runScheduledPendingTasks();
            result.openAfterTimeout = channel.isOpen();
            result.log.addAll(appender.list);
        }
        finally
        {
            channel.finishAndReleaseAll();
            initiatorLogger.setLevel(levelBefore);
            initiatorLogger.detachAppender(appender);
        }
        return result;
    }

    private static void assertTimeoutError(TimedOut timedOut)
    {
        assertThat(timedOut.openBeforeTimeout).isEqualTo(!timedOut.peerClosed);
        assertThat(timedOut.openAfterTimeout).isFalse();
        assertThat(timedOut.logBeforeTimeout).extracting(ILoggingEvent::getLevel).noneMatch(Level.ERROR::equals);
        assertThat(timedOut.at(Level.ERROR)).extracting(ILoggingEvent::getFormattedMessage)
                                            .singleElement(STRING)
                                            .startsWith("Timeout handshaking with " + ABANDONING_PEER + " (on ");
        assertThat(timedOut.log).extracting(ILoggingEvent::getFormattedMessage)
                                .noneMatch(m -> m.contains("no third pre-4.0 handshake message"));
    }

    /** No answer, no warning or error, the channel closed by the timeout with one debug line. */
    private static void assertQuietTimeoutWithoutAFirstMessage(TimedOut timedOut, String as)
    {
        assertThat(timedOut.replies).as(as).isEmpty();
        assertThat(timedOut.openBeforeTimeout).as(as).isEqualTo(!timedOut.peerClosed);
        assertThat(timedOut.openAfterTimeout).as(as).isFalse();
        assertThat(timedOut.log).as(as).extracting(ILoggingEvent::getLevel)
                                .noneMatch(l -> l.isGreaterOrEqual(Level.WARN));
        assertThat(timedOut.logBeforeTimeout).as(as).isEmpty();
        assertThat(timedOut.log).as(as).extracting(ILoggingEvent::getFormattedMessage)
                                .containsExactly("no handshake message from " + ABANDONING_PEER + " within " +
                                                 HandshakeProtocol.TIMEOUT_MILLIS + " ms (on " +
                                                 inboundSettings().bindAddress + "); closing the socket");
    }

    /**
     * No error, no warning, one answer of 11 and the channel closed by the timeout with one debug line, whether the
     * peer left the socket open or closed it.
     */
    private static void assertQuietAbandonedSocket(TimedOut timedOut, int requested)
    {
        assertThat(timedOut.replies).hasSize(1);
        assertThat(timedOut.replies.get(0)).containsExactly(0, 0, 0, DseCompat.DSE_DIALECT);
        assertThat(timedOut.openBeforeTimeout).isEqualTo(!timedOut.peerClosed);
        assertThat(timedOut.openAfterTimeout).isFalse();
        assertThat(timedOut.at(Level.ERROR)).isEmpty();
        assertThat(timedOut.at(Level.WARN)).isEmpty();
        List<String> loggedByTheTimeout = timedOut.log.subList(timedOut.logBeforeTimeout.size(), timedOut.log.size())
                                                      .stream().map(ILoggingEvent::getFormattedMessage)
                                                               .collect(Collectors.toList());
        assertThat(loggedByTheTimeout).containsExactly("no third pre-4.0 handshake message from " + ABANDONING_PEER +
                                                       " (requested version " + requested + ") within " +
                                                       HandshakeProtocol.TIMEOUT_MILLIS + " ms (on " +
                                                       inboundSettings().bindAddress + "); closing the socket");
    }

    /**
     * DSE's plain pre-4.0 first message at 12 answered with 11 and no third message: DSE gave the socket up to
     * reconnect at 11 on a new one (observed with DSE 6.8.65; DSE 6.9.26 sends the third message instead), so the
     * timeout closes the socket quietly, with a debug line and no error.
     */
    @Test
    public void socketAbandonedByDseAfterOurDowngradeIsClosedQuietly()
    {
        dse6();
        assertQuietAbandonedSocket(timeOutAfter(PLAIN_PRE40_AT_12), DseCompat.NET_VERSION_PUBLISHED);
    }

    /** The same socket closed by DSE instead of left open (DSE's code reads a disconnect): the same debug line. */
    @Test
    public void socketClosedByDseAfterOurDowngradeIsQuietToo()
    {
        dse6();
        assertQuietAbandonedSocket(timeOutAfter(true, PLAIN_PRE40_AT_12), DseCompat.NET_VERSION_PUBLISHED);
    }

    /**
     * DSE's own flagged first message answered with 11 and no third message: DSE 6.8.65 gives that socket up and
     * reconnects at 11 on a new one (observed with DSE 6.8.65; DSE 6.9.26 sends the third message instead), so a socket
     * left open is closed quietly by the timeout. A socket left open was not observed (DSE 6.8.65 closes it at once);
     * this covers a DSE version that keeps it open.
     */
    @Test
    public void socketAbandonedByDseAfterItsFlaggedRequestIsClosedQuietly() throws Exception
    {
        dse6();
        for (DseVersion version : DseVersion.values())
            assertQuietAbandonedSocket(timeOutAfter(flaggedMsg1(version)), DseCompat.DSE_VERSION_BYTE);
    }

    /** The same socket closed by DSE at once, as DSE 6.8.65 does: the same debug line, no error. */
    @Test
    public void socketClosedByDseAfterItsFlaggedRequestIsQuiet() throws Exception
    {
        dse6();
        for (DseVersion version : DseVersion.values())
            assertQuietAbandonedSocket(timeOutAfter(true, flaggedMsg1(version)), DseCompat.DSE_VERSION_BYTE);
    }

    /** Part of a third message after our answer, then silence: the same debug line, left open or closed. */
    @Test
    public void partialThirdMessageAfterOurDowngradeIsQuiet()
    {
        dse6();
        byte[] partial = { 0, 0 };
        byte[] together = new byte[PLAIN_PRE40_AT_12.length + partial.length];
        System.arraycopy(PLAIN_PRE40_AT_12, 0, together, 0, PLAIN_PRE40_AT_12.length);
        System.arraycopy(partial, 0, together, PLAIN_PRE40_AT_12.length, partial.length);
        for (boolean peerCloses : new boolean[]{ false, true })
        {
            assertQuietAbandonedSocket(timeOutAfter(peerCloses, PLAIN_PRE40_AT_12, partial),
                                       DseCompat.NET_VERSION_PUBLISHED);
            assertQuietAbandonedSocket(timeOutAfter(peerCloses, together), DseCompat.NET_VERSION_PUBLISHED);
        }
    }

    /** DSE's flagged first message as captured from the given version. */
    private static byte[] flaggedMsg1(DseVersion version) throws IOException
    {
        byte[] flagged = DseFixtures.handshakes(version).get(0).msg1;
        assertThat(flagged[6]).as("DSE's marker in the version byte, " + version)
                              .isEqualTo((byte) DseCompat.DSE_VERSION_BYTE);
        return flagged;
    }

    /**
     * A plain pre-4.0 first message at 10 (a 3.0 peer) or at the version we answer (11), then silence: nothing explains
     * it, the timeout is an error, whether the peer left the socket open or closed it (the timeout is not cancelled
     * then, as upstream).
     */
    @Test
    public void missingThirdMessageAfterARequestAt10Or11IsAnError()
    {
        dse6();
        for (boolean peerCloses : new boolean[]{ false, true })
        {
            for (int version : new int[]{ VERSION_30, DseCompat.DSE_DIALECT })
            {
                TimedOut timedOut = timeOutAfter(peerCloses, plainFirstMessage(version));
                String as = "version " + version + ", peer closes: " + peerCloses;
                assertThat(timedOut.replies).as(as).hasSize(1);
                assertThat(timedOut.replies.get(0)).as(as).containsExactly(0, 0, 0, DseCompat.DSE_DIALECT);
                assertTimeoutError(timedOut);
            }
        }
    }

    /**
     * No bytes or part of DSE's flagged first message, then silence or a close: we never answered and nothing was
     * decoded, so the timeout closes the socket with a debug line, as with the mode off.
     */
    @Test
    public void timeoutWithoutAFirstMessageIsQuiet() throws Exception
    {
        dse6();
        byte[] partial = Arrays.copyOf(flaggedMsg1(DseVersion.DSE_6_8_65), 4);
        for (byte[][] received : new byte[][][]{ {}, { partial } })
        {
            for (boolean peerCloses : new boolean[]{ false, true })
                assertQuietTimeoutWithoutAFirstMessage(timeOutAfter(peerCloses, received),
                                                       "bytes: " + received.length + ", peer closes: " + peerCloses);
        }
    }

    /**
     * With the mode off no bytes, a partial first message and pre-4.0 first messages are never decoded or answered: the
     * timeout closes the socket with a debug line and nothing is logged at WARN or above, also when the peer closed the
     * socket before it fired.
     */
    @Test
    public void timeoutWithoutAFirstMessageIsQuietWithTheModeOff() throws Exception
    {
        none();
        byte[][][] cases = { {}, { Arrays.copyOf(PLAIN_PRE40_AT_12, 4) }, { PLAIN_PRE40_AT_12 },
                             { flaggedMsg1(DseVersion.DSE_6_8_65) } };
        for (byte[][] received : cases)
        {
            for (boolean peerCloses : new boolean[]{ false, true })
            {
                String as = "received " + Arrays.deepToString(received) + ", peer closes: " + peerCloses;
                assertQuietTimeoutWithoutAFirstMessage(timeOutAfter(peerCloses, received), as);
            }
        }
    }

    // ---- DSE_5_1 mode: the handshake of DSE 5.1.51 nodes ----

    /**
     * The handshakes captured between DSE 5.1.51 nodes, replayed against our inbound side in DSE_5_1 mode: the first
     * message at 11 is answered with the second message DSE 5.1.51 answered; the third message completes the handshake
     * at 11, and the message sent with it reaches the messaging pipeline.
     */
    @Test
    public void theCapturedDse51HandshakesCompleteAt11() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        InboundSockets inbound = openInbound();
        try
        {
            InetAddressAndPort endpoint = bindAddress(inbound);
            for (Dse51Fixtures.Handshake captured : DseFixtures.dse51().handshakes())
            {
                // the third message names the client by its address only: recorded with the default storage port
                InetAddress clientAddress = InetAddressAndPort.getByName(captured.client).getAddress();
                InetAddressAndPort client = InetAddressAndPort.getByAddress(clientAddress);
                assertThat(captured.msg1).containsExactly(0xCA, 0x55, 0x2D, 0xFA, 0x00, 0x00, 0x0B, 0x00);
                CountDownLatch delivered = new CountDownLatch(1);
                Predicate<Message<?>> sink = message -> {
                    if (message.verb() != Verb.GOSSIP_DIGEST_SYN || !message.from().equals(client))
                        return true;
                    delivered.countDown();
                    return false;
                };
                MessagingService.instance().inboundSink.add(sink);
                try (Socket socket = new Socket(endpoint.getAddress(), endpoint.getPort()))
                {
                    socket.setSoTimeout(10_000);
                    DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                    out.write(captured.msg1);
                    out.flush();
                    byte[] reply = new byte[4];
                    new DataInputStream(socket.getInputStream()).readFully(reply);
                    assertThat(reply).as(captured.client).containsExactly(captured.msg2);
                    out.write(concat(captured.msg3, captured.message1));
                    out.flush();
                    awaitKnown(client);
                    assertThat(MessagingService.instance().versions.getRaw(client)).isEqualTo(DseCompat.DSE_DIALECT);
                    assertThat(delivered.await(10, TimeUnit.SECONDS)).as("the message sent with the third message")
                                                                     .isTrue();
                }
                finally
                {
                    MessagingService.instance().inboundSink.remove(sink);
                    MessagingService.instance().versions.reset(client);
                }
            }
        }
        finally
        {
            inbound.close().await(1L, TimeUnit.SECONDS);
        }
    }

    /**
     * Our side of the handshake with a DSE 5.1.51 node, which answers with its own version, 11: the 8-byte first
     * message at 11 (the captured one, but for the connection type bits, which DSE 5.1 ignores), then the third message
     * as DSE 5.1.51 sends it.
     */
    @Test
    public void weConnectToADse51NodeAsDse51NodesDo() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        Dse51Fixtures.Handshake captured = DseFixtures.dse51().handshakes().get(0);
        try (FakeDse dse51 = new FakeDse(1, DseCompat.DSE_DIALECT))
        {
            OutboundConnectionSettings settings = settings(dse51.endpoint());
            Result<MessagingSuccess> result = connect(dse51.endpoint(), DseCompat.DSE_DIALECT)
                                              .get(20, TimeUnit.SECONDS);
            assertThat(result.outcome).isEqualTo(Result.Outcome.SUCCESS);
            assertThat(result.success().messagingVersion).isEqualTo(DseCompat.DSE_DIALECT);
            byte[] sent = dse51.firstMessages.get(0);
            assertThat(sent).hasSameSizeAs(captured.msg1);
            assertThat(Arrays.copyOf(sent, 7)).containsExactly(Arrays.copyOf(captured.msg1, 7));
            // the compression and streaming bits, the only flag bits Apache Cassandra 3.11 reads
            assertThat(sent[7] & 0x0C).isEqualTo(captured.msg1[7] & 0x0C);
            result.success().channel.close();
            dse51.thread.join(10_000);
            byte[] expected = concat(new byte[]{ 0, 0, 0, 11, 4 }, settings.from.getAddress().getAddress());
            assertThat(dse51.thirdMessages).singleElement()
                                           .satisfies(third -> assertThat(third).containsExactly(expected));
        }
    }

    /**
     * A DSE 5.1 node started with -Dcassandra.force_3_0_protocol_version=true gossips and answers 10: in DSE_5_1 mode a
     * request at 10 goes out at 11, and the answer 10 is incompatible.
     */
    @Test
    public void aDse51NodeAt10IsRefused() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try (FakeDse dse51 = new FakeDse(1, VERSION_30))
        {
            Result<MessagingSuccess> result = connect(dse51.endpoint(), VERSION_30).get(20, TimeUnit.SECONDS);
            assertThat(result.outcome).isEqualTo(Result.Outcome.INCOMPATIBLE);
            assertThat((dse51.firstMessages.get(0)[6] & 0xFF)).isEqualTo(DseCompat.DSE_DIALECT);
        }
    }
}
