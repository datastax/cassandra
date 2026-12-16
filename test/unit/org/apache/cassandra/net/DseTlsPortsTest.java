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

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.InputStream;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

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
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions.InternodeEncryption;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.AbstractNetworkTopologySnitch;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIP_DISABLE_THREAD_VALIDATION;
import static org.apache.cassandra.config.CassandraRelevantProperties.SSL_STORAGE_PORT;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.VERSION_DS_11;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The internode TLS ports of the DSE 6 compatibility mode ({@link DseTlsPorts}): with internode encryption on, a node
 * in {@code DSE_6_8} or {@code DSE_6_9} also listens, TLS only, on {@code ssl_storage_port} when
 * {@code legacy_ssl_storage_port_enabled} is false, because DSE 6 nodes dial an upgraded node there for the connections
 * they encrypt (DSE 6.8 and 6.9 before 6.9.7 always, DSE 6.9.7+ once it has stored a messaging version below DSE
 * 6.9.7's for the node); it dials a DSE 6 peer on {@code ssl_storage_port} below DSE 6.9.7 and on {@code storage_port}
 * from 6.9.7 on, by the DSE version gossip, a DSE announcement ({@link AnnouncedDsePeers}) or the stored release gives,
 * and by {@code legacy_ssl_storage_port_enabled} when none does. With {@code NONE} the sockets and the ports are the
 * upstream ones. {@code DSE_5_1} listens in the same cases and dials every encrypted pre-4.0 connection on
 * {@code ssl_storage_port}.
 */
public class DseTlsPortsTest
{
    private static final int DSE_DIALECT = DseCompat.DSE_DIALECT;
    private static final CassandraVersion DSE_68_RELEASE = new CassandraVersion(DseVersion.DSE_6_8_65.releaseVersion);
    private static final CassandraVersion DSE_69_RELEASE = new CassandraVersion(DseVersion.DSE_6_9_26.releaseVersion);
    /** The values of {@code optional} the socket tests run with: unset, false and true. */
    private static final Boolean[] OPTIONAL = { null, false, true };
    private static final String INFO_PREFIX = "DSE compatibility mode: also listening with TLS only on ";

    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void startup()
    {
        // the gossiper checks that state changes run on the gossip stage; the property is read when the class
        // initialises
        try (WithProperties properties = new WithProperties().set(GOSSIP_DISABLE_THREAD_VALIDATION, true))
        {
            SchemaLoader.prepareServer();
            Gossiper.instance.getClass();
        }
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    private static void mode(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
    }

    private static ServerEncryptionOptions encryption(InternodeEncryption internodeEncryption, boolean legacyPort)
    {
        return encryption(internodeEncryption, legacyPort, null);
    }

    /** With {@code optional} null the setting is left unset (then true for dc and rack). */
    private static ServerEncryptionOptions encryption(InternodeEncryption internodeEncryption, boolean legacyPort,
                                                      @Nullable Boolean optional)
    {
        ServerEncryptionOptions options = new ServerEncryptionOptions().withInternodeEncryption(internodeEncryption)
                                                                       .withLegacySslStoragePort(legacyPort);
        return optional == null ? options : options.withOptional(optional.booleanValue());
    }

    /** The ports the sockets of a node with these options bind (none is opened). */
    private static List<Integer> boundPorts(ServerEncryptionOptions encryption)
    {
        InboundSockets sockets = new InboundSockets(new InboundConnectionSettings().withEncryption(encryption));
        return sockets.sockets().stream()
                      .map(s -> s.settings.bindAddress.getPort())
                      .sorted()
                      .collect(Collectors.toList());
    }

    /** The extra socket is bound in a DSE mode only, with internode encryption on and the legacy port setting false. */
    @Test
    public void theExtraSocketIsBoundOnlyInADseModeWithEncryptionAndNoLegacyPort()
    {
        int storage = DatabaseDescriptor.getStoragePort();
        int ssl = DatabaseDescriptor.getSSLStoragePort();
        assertThat(ssl).isNotEqualTo(storage);
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ modeBefore,
                                                                             StorageCompatibilityMode.DSE_6_8,
                                                                             StorageCompatibilityMode.DSE_5_1 })
        {
            mode(mode);
            for (InternodeEncryption internodeEncryption : InternodeEncryption.values())
            {
                for (boolean legacyPort : new boolean[]{ false, true })
                {
                    for (Boolean optional : OPTIONAL)
                    {
                        ServerEncryptionOptions options = encryption(internodeEncryption, legacyPort, optional);
                        boolean forDse = mode.isDse() && internodeEncryption != InternodeEncryption.none && !legacyPort;
                        String as = mode + ", internode_encryption " + internodeEncryption +
                                    ", legacy_ssl_storage_port_enabled " + legacyPort + ", optional " + optional;
                        assertThat(DseTlsPorts.listensOnSslStoragePortForDse(options)).as(as).isEqualTo(forDse);
                        // upstream: storage_port, plus ssl_storage_port with the legacy setting
                        List<Integer> expected = legacyPort || forDse ? List.of(storage, ssl) : List.of(storage);
                        assertThat(boundPorts(options)).as(as).isEqualTo(expected);
                    }
                }
            }
        }
        mode(StorageCompatibilityMode.DSE_6_8);
        assertThat(DseTlsPorts.listensOnSslStoragePortForDse(null)).isFalse();
    }

    /**
     * The extra socket requires TLS whatever internode_encryption and optional, as the legacy socket of upstream does
     * (the in-JVM {@code Dse6InternodeTlsPortTest} checks that it refuses a plain connection).
     */
    @Test
    public void theExtraSocketRequiresTls()
    {
        mode(StorageCompatibilityMode.DSE_6_8);
        for (InternodeEncryption internodeEncryption : new InternodeEncryption[]{ InternodeEncryption.all,
                                                                                  InternodeEncryption.dc,
                                                                                  InternodeEncryption.rack })
        {
            for (Boolean optional : OPTIONAL)
            {
                String as = internodeEncryption + ", optional " + optional;
                ServerEncryptionOptions options = encryption(internodeEncryption, false, optional);
                InboundSockets sockets = new InboundSockets(new InboundConnectionSettings().withEncryption(options));
                int sslPort = DatabaseDescriptor.getSSLStoragePort();
                List<InboundSockets.InboundSocket> ssl =
                    sockets.sockets().stream()
                           .filter(s -> s.settings.bindAddress.getPort() == sslPort)
                           .collect(Collectors.toList());
                assertThat(ssl).as(as).hasSize(1);
                assertThat(ssl.get(0).settings.encryption.internode_encryption).as(as)
                                                                              .isEqualTo(InternodeEncryption.all);
                assertThat(ssl.get(0).settings.encryption.getOptional()).as(as).isFalse();
            }
        }
    }

    /** Both sockets of a DSE_6 node with internode encryption and no legacy port setting open and listen. */
    @Test
    public void bothSocketsOpen() throws Exception
    {
        mode(StorageCompatibilityMode.DSE_6_8);
        ServerEncryptionOptions options = encryption(InternodeEncryption.all, false).withOptional(false);
        InboundSockets sockets = new InboundSockets(new InboundConnectionSettings().withEncryption(options));
        try
        {
            sockets.open().sync();
            assertThat(sockets.isListening()).isTrue();
            assertThat(sockets.sockets().stream().map(s -> s.settings.bindAddress.getPort()))
            .containsExactlyInAnyOrder(DatabaseDescriptor.getStoragePort(), DatabaseDescriptor.getSSLStoragePort());
        }
        finally
        {
            sockets.close().await();
        }
        assertThat(sockets.isListening()).isFalse();
    }

    /**
     * With ssl_storage_port equal to storage_port the socket on storage_port is the one DSE dials: nothing is added.
     */
    @Test
    public void noExtraSocketWhenBothPortsAreEqual()
    {
        mode(StorageCompatibilityMode.DSE_6_8);
        try (WithProperties properties = new WithProperties().set(SSL_STORAGE_PORT,
                                                                  DatabaseDescriptor.getStoragePort()))
        {
            assertThat(DatabaseDescriptor.getSSLStoragePort()).isEqualTo(DatabaseDescriptor.getStoragePort());
            ServerEncryptionOptions options = encryption(InternodeEncryption.all, false);
            assertThat(DseTlsPorts.listensOnSslStoragePortForDse(options)).isFalse();
            assertThat(boundPorts(options)).containsExactly(DatabaseDescriptor.getStoragePort());
        }
    }

    /** The extra socket is logged at INFO with its address and the reason; nothing is logged with NONE. */
    @Test
    public void theExtraSocketIsLogged()
    {
        Logger logger = (Logger) LoggerFactory.getLogger(InboundSockets.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try
        {
            mode(modeBefore);
            boundPorts(encryption(InternodeEncryption.all, false));
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage().startsWith(INFO_PREFIX));
            // with the legacy port setting the socket is the upstream one: nothing to explain
            mode(StorageCompatibilityMode.DSE_6_8);
            boundPorts(encryption(InternodeEncryption.all, true));
            assertThat(appender.list).noneMatch(e -> e.getFormattedMessage().startsWith(INFO_PREFIX));

            mode(StorageCompatibilityMode.DSE_6_8);
            boundPorts(encryption(InternodeEncryption.dc, false));
            mode(StorageCompatibilityMode.DSE_5_1);
            boundPorts(encryption(InternodeEncryption.all, false));
            List<ILoggingEvent> logged = appender.list.stream()
                                                      .filter(e -> e.getFormattedMessage().startsWith(INFO_PREFIX))
                                                      .collect(Collectors.toList());
            assertThat(logged).hasSize(2);
            int sslPort = DatabaseDescriptor.getSSLStoragePort();
            InetAddressAndPort ssl = FBUtilities.getLocalAddressAndPort().withPort(sslPort);
            assertThat(logged).allSatisfy(e -> {
                assertThat(e.getLevel()).isEqualTo(Level.INFO);
                assertThat(e.getFormattedMessage()).isEqualTo(INFO_PREFIX + ssl + " (ssl_storage_port) for DSE nodes");
            });
        }
        finally
        {
            logger.detachAppender(appender);
        }
    }

    /** A gossiped DSE version of 6.9.7 or later listens with TLS on storage_port, an earlier one does not. */
    @Test
    public void theGossipedDseVersionDecides() throws Exception
    {
        int[] versions = { DseCompat.DSE_60_VERSION, DseCompat.DSE_603_VERSION, DseCompat.DSE_68_VERSION,
                           DseCompat.DSE_681_VERSION, DseCompat.DSE_69_VERSION, DseCompat.DSE_697_VERSION, 7 << 8 };
        for (int i = 0; i < versions.length; i++)
        {
            int storage = DatabaseDescriptor.getStoragePort();
            InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0." + (220 + i) + ':' + storage);
            DseFixtures.gossipDse6Node(peer, releaseOf(versions[i]), versions[i]);
            try
            {
                assertThat(DseTlsPorts.listensTlsOnStoragePort(peer)).as("version " + versions[i])
                .isEqualTo(versions[i] >= DseCompat.DSE_697_VERSION);
            }
            finally
            {
                Gossiper.instance.unsafeAnnulEndpoint(peer);
            }
        }
    }

    /** A stored DSE 6 release of 6.9.7 or later listens with TLS on storage_port; any other release is unknown. */
    @Test
    public void theStoredReleaseDecides()
    {
        for (String below : new String[]{ DseVersion.DSE_6_8_65.releaseVersion, "4.0.0.680", "4.0.0.681", "4.0.0.690",
                                          "4.0.0.696", "4.0.0.6012", "4.0.0.678" })
            assertThat(listens(below)).as(below).isFalse();
        for (String from697 : new String[]{ DseVersion.DSE_6_9_26.releaseVersion, "4.0.0.697", "4.0.0.6910" })
            assertThat(listens(from697)).as(from697).isTrue();
        for (String notDse : new String[]{ "4.0.0", "4.0.0.42", "4.0.0.7012", "4.0.0.68650", "4.0.11.0", "5.0.7.0",
                                           "3.11.17" })
            assertThat(listens(notDse)).as(notDse).isNull();
        assertThat(DseTlsPorts.isDse697OrLater(null)).isNull();
    }

    private static Boolean listens(String release)
    {
        return DseTlsPorts.isDse697OrLater(new CassandraVersion(release));
    }

    /**
     * The outbound port in the DSE 6 mode: gossip's NET_VERSION first (a DSE one, or one below 256 that is no DSE
     * node's), then the DSE version the peer's address announced, then the stored release (no gossip state, or one
     * without NET_VERSION, as right after a restart), then the setting; never for an unencrypted connection or a peer
     * at 4.0 or later, never with NONE.
     */
    @Test
    public void theOutboundPortOfADsePeer() throws Exception
    {
        int storage = DatabaseDescriptor.getStoragePort();
        int ssl = DatabaseDescriptor.getSSLStoragePort();
        InetAddressAndPort dse697Gossiped = InetAddressAndPort.getByName("127.0.0.231:" + storage);
        InetAddressAndPort dse68Gossiped = InetAddressAndPort.getByName("127.0.0.232:" + storage);
        InetAddressAndPort dse69Stored = InetAddressAndPort.getByName("127.0.0.233:" + storage);
        InetAddressAndPort dse68Stored = InetAddressAndPort.getByName("127.0.0.234:" + storage);
        InetAddressAndPort upgradedGossiped = InetAddressAndPort.getByName("127.0.0.235:" + storage);
        InetAddressAndPort unknown = InetAddressAndPort.getByName("127.0.0.236:" + storage);
        InetAddressAndPort dse68SavedState = InetAddressAndPort.getByName("127.0.0.237:" + storage);
        InetAddressAndPort hcd12AtTheDialect = InetAddressAndPort.getByName("127.0.0.238:" + storage);
        // nodes rolled back to DSE whose gossip state is still the stale one of this software: the DSE version their
        // address announced picks the port
        InetAddressAndPort rolledBackTo69 = InetAddressAndPort.getByName("127.0.0.247:" + storage);
        InetAddressAndPort rolledBackTo697 = InetAddressAndPort.getByName("127.0.0.248:" + storage);
        // a gossiped DSE version beats the announcement; the announcement beats the stored release
        InetAddressAndPort dse68GossipedAnnounced697 = InetAddressAndPort.getByName("127.0.0.249:" + storage);
        InetAddressAndPort dse68StoredAnnounced697 = InetAddressAndPort.getByName("127.0.0.250:" + storage);
        try
        {
            DseFixtures.gossipDse6Node(dse697Gossiped, DseVersion.DSE_6_9_26, DseCompat.DSE_697_VERSION);
            // a saved endpoint after a restart: a gossip state with no NET_VERSION yet
            Gossiper.instance.addSavedEndpoint(dse68SavedState);
            // HCD 1.2 gossips its own current version, 101 by default, whatever version it speaks with this node: no
            // DSE node, whatever a stale stored release says
            Gossiper.instance.initializeNodeUnsafe(hcd12AtTheDialect, UUID.randomUUID(), VERSION_DS_11, 1);
            Nodes.peers().update(dse68SavedState, p -> p.setReleaseVersion(DSE_68_RELEASE), true);
            Nodes.peers().update(hcd12AtTheDialect, p -> p.setReleaseVersion(DSE_68_RELEASE), true);
            DseFixtures.gossipDse6Node(dse68Gossiped, DseVersion.DSE_6_8_65, DseCompat.DSE_681_VERSION);
            Gossiper.instance.initializeNodeUnsafe(upgradedGossiped, UUID.randomUUID(), VERSION_40, 1);
            Nodes.peers().update(dse69Stored, p -> p.setReleaseVersion(DSE_69_RELEASE), true);
            Nodes.peers().update(dse68Stored, p -> p.setReleaseVersion(DSE_68_RELEASE), true);
            // gossip has the last word: a stale stored release of an upgraded node is not read
            Nodes.peers().update(upgradedGossiped, p -> p.setReleaseVersion(DSE_68_RELEASE), true);
            Gossiper.instance.initializeNodeUnsafe(rolledBackTo69, UUID.randomUUID(), VERSION_40, 1);
            AnnouncedDsePeers.record(rolledBackTo69.getAddress(), DseCompat.DSE_69_VERSION);
            Gossiper.instance.initializeNodeUnsafe(rolledBackTo697, UUID.randomUUID(), VERSION_40, 1);
            AnnouncedDsePeers.record(rolledBackTo697.getAddress(), DseCompat.DSE_697_VERSION);
            DseFixtures.gossipDse6Node(dse68GossipedAnnounced697, DseVersion.DSE_6_8_65,
                                       DseCompat.DSE_681_VERSION);
            AnnouncedDsePeers.record(dse68GossipedAnnounced697.getAddress(), DseCompat.DSE_697_VERSION);
            Nodes.peers().update(dse68StoredAnnounced697, p -> p.setReleaseVersion(DSE_68_RELEASE), true);
            AnnouncedDsePeers.record(dse68StoredAnnounced697.getAddress(), DseCompat.DSE_697_VERSION);

            mode(StorageCompatibilityMode.DSE_6_8);
            assertThat(DseTlsPorts.listensTlsOnStoragePort(dse697Gossiped)).isTrue();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(dse68Gossiped)).isFalse();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(dse69Stored)).isTrue();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(dse68Stored)).isFalse();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(upgradedGossiped)).isNull();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(unknown)).isNull();
            assertThat(Gossiper.instance.getEndpointStateForEndpoint(dse68SavedState)).isNotNull();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(dse68SavedState)).isFalse();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(hcd12AtTheDialect)).isNull();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(rolledBackTo69)).isFalse();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(rolledBackTo697)).isTrue();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(dse68GossipedAnnounced697)).isFalse();
            assertThat(DseTlsPorts.listensTlsOnStoragePort(dse68StoredAnnounced697)).isTrue();

            for (boolean legacyPort : new boolean[]{ false, true })
            {
                ServerEncryptionOptions options = encryption(InternodeEncryption.all, legacyPort);
                assertThat(port(dse697Gossiped, options, DSE_DIALECT)).isEqualTo(storage);
                assertThat(port(dse69Stored, options, DSE_DIALECT)).isEqualTo(storage);
                assertThat(port(dse68Gossiped, options, DSE_DIALECT)).isEqualTo(ssl);
                assertThat(port(dse68Stored, options, DSE_DIALECT)).isEqualTo(ssl);
                assertThat(port(upgradedGossiped, options, DSE_DIALECT)).isEqualTo(legacyPort ? ssl : storage);
                assertThat(port(unknown, options, DSE_DIALECT)).isEqualTo(legacyPort ? ssl : storage);
                assertThat(port(dse68SavedState, options, DSE_DIALECT)).isEqualTo(ssl);
                assertThat(port(hcd12AtTheDialect, options, DSE_DIALECT)).isEqualTo(legacyPort ? ssl : storage);
                assertThat(port(rolledBackTo69, options, DSE_DIALECT)).isEqualTo(ssl);
                assertThat(port(rolledBackTo697, options, DSE_DIALECT)).isEqualTo(storage);
                assertThat(port(dse68GossipedAnnounced697, options, DSE_DIALECT)).isEqualTo(ssl);
                assertThat(port(dse68StoredAnnounced697, options, DSE_DIALECT)).isEqualTo(storage);
                // a peer at 4.0 or later is always dialled on storage_port
                assertThat(port(dse68Gossiped, options, current_version)).isEqualTo(storage);
                assertThat(port(dse68Gossiped, options, VERSION_40)).isEqualTo(storage);
            }
            // an unencrypted connection (internode_encryption none, or dc/rack within the data center: see
            // theOutboundPortFollowsTheEncryptionOfTheDataCenter) is left alone
            assertThat(port(dse68Gossiped, null, DSE_DIALECT)).isEqualTo(storage);

            mode(modeBefore);
            for (boolean legacyPort : new boolean[]{ false, true })
            {
                OutboundConnectionSettings settings = settings(dse68Gossiped,
                                                               encryption(InternodeEncryption.all, legacyPort));
                // no pre-4.0 port choice upstream, whatever the peer's DSE version
                assertThat(DseTlsPorts.withDsePort(settings, DSE_DIALECT)).isSameAs(settings);
            }
        }
        finally
        {
            for (InetAddressAndPort peer : Set.of(dse697Gossiped, dse68Gossiped, upgradedGossiped, dse68SavedState,
                                                  hcd12AtTheDialect, rolledBackTo69, rolledBackTo697,
                                                  dse68GossipedAnnounced697))
                Gossiper.instance.unsafeAnnulEndpoint(peer);
            for (InetAddressAndPort peer : Set.of(dse69Stored, dse68Stored, upgradedGossiped, dse68SavedState,
                                                  hcd12AtTheDialect, dse68StoredAnnounced697))
                Nodes.peers().remove(peer, true, true);
            AnnouncedDsePeers.forgetAll();
        }
    }

    /**
     * With internode_encryption dc, through the defaults of an outbound connection (the node's encryption options,
     * which the snitch applies or not): a DSE 6.8 peer in the local data center is dialled without encryption on
     * storage_port, one in another data center with encryption on ssl_storage_port.
     */
    @Test
    public void theOutboundPortFollowsTheEncryptionOfTheDataCenter() throws Exception
    {
        int storage = DatabaseDescriptor.getStoragePort();
        int ssl = DatabaseDescriptor.getSSLStoragePort();
        InetAddressAndPort sameDc = InetAddressAndPort.getByName("127.0.0.241:" + storage);
        InetAddressAndPort otherDc = InetAddressAndPort.getByName("127.0.0.242:" + storage);
        IEndpointSnitch snitchBefore = DatabaseDescriptor.getEndpointSnitch();
        ServerEncryptionOptions encryptionBefore = DatabaseDescriptor.getInternodeMessagingEncyptionOptions();
        try
        {
            DatabaseDescriptor.setEndpointSnitch(new AbstractNetworkTopologySnitch()
            {
                @Override
                public String getRack(InetAddressAndPort endpoint)
                {
                    return "rack1";
                }

                @Override
                public String getDatacenter(InetAddressAndPort endpoint)
                {
                    return endpoint.equals(otherDc) ? "dc2" : "dc1";
                }
            });
            DatabaseDescriptor.setInternodeMessagingEncyptionOptions(encryption(InternodeEncryption.dc, false));
            for (InetAddressAndPort peer : List.of(sameDc, otherDc))
                Nodes.peers().update(peer, p -> p.setReleaseVersion(DSE_68_RELEASE), true);
            mode(StorageCompatibilityMode.DSE_6_8);

            OutboundConnectionSettings local = new OutboundConnectionSettings(sameDc)
                                               .withConnectTo(sameDc)
                                               .withDefaults(ConnectionCategory.MESSAGING);
            assertThat(local.encryption).isNull();
            assertThat(DseTlsPorts.withDsePort(local, DSE_DIALECT).connectTo().getPort()).isEqualTo(storage);

            OutboundConnectionSettings remote = new OutboundConnectionSettings(otherDc)
                                                .withConnectTo(otherDc)
                                                .withDefaults(ConnectionCategory.MESSAGING);
            assertThat(remote.encryption).isNotNull();
            assertThat(DseTlsPorts.withDsePort(remote, DSE_DIALECT).connectTo().getPort()).isEqualTo(ssl);
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(snitchBefore);
            DatabaseDescriptor.setInternodeMessagingEncyptionOptions(encryptionBefore);
            for (InetAddressAndPort peer : List.of(sameDc, otherDc))
                Nodes.peers().remove(peer, true, true);
        }
    }

    /**
     * An encrypted connection at the dialect, made by {@link OutboundConnection}, reaches a DSE 6.8.1+ peer on
     * ssl_storage_port and a DSE 6.9.7+ peer on storage_port: each peer listens, with TLS only, on that port alone (a
     * node of this software in DSE_6_8 or DSE_6_9, which answers the pre-4.0 handshake as DSE does).
     */
    @Test
    public void anOutboundConnectionDialsThePortOfTheDseVersion() throws Throwable
    {
        int storage = DatabaseDescriptor.getStoragePort();
        int ssl = DatabaseDescriptor.getSSLStoragePort();
        connectsOnPort(InetAddressAndPort.getByName("127.0.0.243:" + storage), DseCompat.DSE_681_VERSION, ssl);
        connectsOnPort(InetAddressAndPort.getByName("127.0.0.244:" + storage), DseCompat.DSE_697_VERSION, storage);
    }

    /**
     * A node rolled back to DSE 6.8.65 with internode_encryption all, of which this node still has the gossip state
     * and the version of a node of this software, and no other node relays its new state: its flagged first message,
     * given up, then its plain one at 11 with the third message, both with TLS on this node's ssl_storage_port (the
     * extra socket of the mode), make this node connect to it at the dialect on ssl_storage_port, the only port it
     * listens on.
     */
    @Test
    public void aNodeRolledBackToDse68IsDialledOnSslStoragePort() throws Throwable
    {
        int storage = DatabaseDescriptor.getStoragePort();
        int ssl = DatabaseDescriptor.getSSLStoragePort();
        InetAddressAndPort rolledBack = InetAddressAndPort.getByName("127.0.0.245:" + storage);
        InetAddressAndPort local = InetAddressAndPort.getByName("127.0.0.246:" + storage);
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        ServerEncryptionOptions tlsOnly = DseTlsFallbackTest.optionalTls().withOptional(false);
        mode(StorageCompatibilityMode.NONE);
        InboundSockets dse = new InboundSockets(List.of(new InboundConnectionSettings()
                                                        .withBindAddress(rolledBack.withPort(ssl))
                                                        .withEncryption(tlsOnly)));
        mode(StorageCompatibilityMode.DSE_6_8);
        // TLS only on storage_port and, through the extra socket of the mode, on ssl_storage_port
        InboundSockets inbound = new InboundSockets(List.of(new InboundConnectionSettings().withBindAddress(local)
                                                                                            .withEncryption(tlsOnly)));
        assertThat(inbound.sockets()).hasSize(2);
        OutboundConnection connection = null;
        try
        {
            dse.open().sync();
            inbound.open().sync();
            Gossiper.instance.initializeNodeUnsafe(rolledBack, UUID.randomUUID(), VERSION_40, 1);
            Nodes.peers().update(rolledBack, p -> p.setReleaseVersion(new CassandraVersion("5.0.7.0")), true);
            versions.set(rolledBack, current_version);

            InetAddressAndPort localSsl = local.withPort(ssl);
            try (Socket socket = tlsSocket(localSsl, rolledBack))
            {
                socket.setSoTimeout(10_000);
                socket.getOutputStream().write(DseFixtures.handshakes(DseVersion.DSE_6_8_65).get(0).msg1);
                assertThat(new DataInputStream(socket.getInputStream()).readInt()).isEqualTo(DSE_DIALECT);
            }
            try (Socket socket = tlsSocket(localSsl, rolledBack))
            {
                socket.setSoTimeout(10_000);
                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                out.write(DseHandshakeTest.plainFirstMessage(DSE_DIALECT));
                assertThat(new DataInputStream(socket.getInputStream()).readInt()).isEqualTo(DSE_DIALECT);
                out.write(DseHandshakeTest.bytes(new HandshakeProtocol.ConfirmOutboundPre40(DSE_DIALECT, rolledBack)
                                                 .encode()));
                out.flush();
                Util.spinAssertEquals("recorded at the dialect", DSE_DIALECT, () -> versions.getRaw(rolledBack),
                                      10, TimeUnit.SECONDS);
            }

            connection = DseTlsFallbackTest.initiateOutbound(rolledBack);
            Util.spinAssertEquals("connected to ssl_storage_port", true, connection::isConnected, 30, TimeUnit.SECONDS);
            assertThat(connection.messagingVersion()).isEqualTo(DSE_DIALECT);
        }
        finally
        {
            if (connection != null)
                connection.close(false).get(10, TimeUnit.SECONDS);
            inbound.close().await(10, TimeUnit.SECONDS);
            dse.close().await(10, TimeUnit.SECONDS);
            Gossiper.instance.unsafeAnnulEndpoint(rolledBack);
            Nodes.peers().remove(rolledBack, true, true);
            versions.reset(rolledBack);
            versions.reset(FBUtilities.getBroadcastAddressAndPort());
            AnnouncedDsePeers.forgetAll();
        }
    }

    /** A client socket with TLS, trusting the test certificates, from {@code from}'s address to {@code to}. */
    private static Socket tlsSocket(InetAddressAndPort to, InetAddressAndPort from) throws Exception
    {
        // the truststore of the inbound settings
        ServerEncryptionOptions tls = DseTlsFallbackTest.optionalTls();
        KeyStore trusted = KeyStore.getInstance("JKS");
        try (InputStream in = Files.newInputStream(Paths.get(tls.truststore)))
        {
            trusted.load(in, tls.truststore_password.toCharArray());
        }
        TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(trusted);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, trust.getTrustManagers(), null);
        return context.getSocketFactory().createSocket(to.getAddress(), to.getPort(), from.getAddress(), 0);
    }

    /** The DSE release whose node gossips {@code dseVersion}: 6.9.26 from 6.9 on, 6.8.65 before. */
    private static DseVersion releaseOf(int dseVersion)
    {
        return dseVersion >= DseCompat.DSE_69_VERSION ? DseVersion.DSE_6_9_26 : DseVersion.DSE_6_8_65;
    }

    private static void connectsOnPort(InetAddressAndPort peer, int gossipedDseVersion, int port) throws Throwable
    {
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        InboundConnectionSettings tlsOnly = new InboundConnectionSettings()
                                            .withBindAddress(peer.withPort(port))
                                            .withEncryption(DseTlsFallbackTest.optionalTls().withOptional(false));
        // bound outside the mode, so that the extra socket of the DSE 6 mode does not listen on ssl_storage_port too
        mode(StorageCompatibilityMode.NONE);
        InboundSockets inbound = new InboundSockets(List.of(tlsOnly));
        mode(StorageCompatibilityMode.DSE_6_8);
        OutboundConnection connection = null;
        try
        {
            inbound.open().sync();
            assertThat(inbound.sockets()).extracting(s -> s.settings.bindAddress).containsExactly(peer.withPort(port));
            DseFixtures.gossipDse6Node(peer, releaseOf(gossipedDseVersion), gossipedDseVersion);
            versions.reset(peer);
            versions.assume(peer, DSE_DIALECT);
            connection = DseTlsFallbackTest.initiateOutbound(peer);
            Util.spinAssertEquals("connected to port " + port, true, connection::isConnected, 30, TimeUnit.SECONDS);
            assertThat(connection.messagingVersion()).isEqualTo(DSE_DIALECT);
        }
        finally
        {
            if (connection != null)
                connection.close(false).get(10, TimeUnit.SECONDS);
            inbound.close().await(10, TimeUnit.SECONDS);
            Gossiper.instance.unsafeAnnulEndpoint(peer);
            versions.reset(peer);
            // the peer's inbound side recorded this node's address
            versions.reset(FBUtilities.getBroadcastAddressAndPort());
        }
    }

    /**
     * DSE_5_1 mode, the port rule of Apache Cassandra 3.11: an encrypted connection at a pre-4.0 version goes to
     * ssl_storage_port, whatever the peer's gossip or release and the legacy port setting; a connection at 4.0 or later
     * and an unencrypted one keep storage_port.
     */
    @Test
    public void aDse51PeerIsDialledOnSslStoragePort() throws Exception
    {
        int storage = DatabaseDescriptor.getStoragePort();
        int ssl = DatabaseDescriptor.getSSLStoragePort();
        InetAddressAndPort gossiped = InetAddressAndPort.getByName("127.0.0.251:" + storage);
        InetAddressAndPort dse697 = InetAddressAndPort.getByName("127.0.0.252:" + storage);
        InetAddressAndPort stored = InetAddressAndPort.getByName("127.0.0.253:" + storage);
        InetAddressAndPort unknown = InetAddressAndPort.getByName("127.0.0.254:" + storage);
        try
        {
            Gossiper.instance.initializeNodeUnsafe(gossiped, UUID.randomUUID(), DSE_DIALECT, 1);
            DseFixtures.gossipDse6Node(dse697, DseVersion.DSE_6_9_26, DseCompat.DSE_697_VERSION);
            CassandraVersion release = new CassandraVersion(Dse51Fixtures.RELEASE_VERSION);
            Nodes.peers().update(stored, p -> p.setReleaseVersion(release), true);
            mode(StorageCompatibilityMode.DSE_5_1);
            for (boolean legacyPort : new boolean[]{ false, true })
            {
                ServerEncryptionOptions options = encryption(InternodeEncryption.all, legacyPort);
                for (InetAddressAndPort peer : List.of(gossiped, dse697, stored, unknown))
                {
                    String as = peer + ", legacy " + legacyPort;
                    assertThat(port(peer, options, DSE_DIALECT)).as(as).isEqualTo(ssl);
                    assertThat(port(peer, options, MessagingService.VERSION_30)).as(as).isEqualTo(ssl);
                    assertThat(port(peer, options, current_version)).as(as).isEqualTo(storage);
                    assertThat(port(peer, null, DSE_DIALECT)).as(as).isEqualTo(storage);
                }
            }
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(gossiped);
            Gossiper.instance.unsafeAnnulEndpoint(dse697);
            Nodes.peers().remove(stored, true, true);
        }
    }

    /**
     * DSE_5_1 mode: an encrypted connection to a peer not known at 4.0 or later is not retried in plain text; a peer
     * known at 4.0 or later keeps the upstream plain-text retry.
     */
    @Test
    public void thePlainTextRetryIsRefusedTowardsDse51Peers() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.250:" + DatabaseDescriptor.getStoragePort());
        OutboundConnectionSettings settings = settings(peer, encryption(InternodeEncryption.all, false));
        mode(StorageCompatibilityMode.DSE_5_1);
        EndpointMessagingVersions unknown = new EndpointMessagingVersions();
        EndpointMessagingVersions dse51 = new EndpointMessagingVersions();
        dse51.set(peer, DSE_DIALECT);
        EndpointMessagingVersions upgraded = new EndpointMessagingVersions();
        upgraded.set(peer, current_version);
        assertThat(DseTlsPorts.refusesPlainTextRetry(settings, current_version, unknown, unknown)).isTrue();
        assertThat(DseTlsPorts.refusesPlainTextRetry(settings, current_version, unknown, dse51)).isTrue();
        assertThat(DseTlsPorts.refusesPlainTextRetry(settings, DSE_DIALECT, upgraded, upgraded)).isTrue();
        assertThat(DseTlsPorts.refusesPlainTextRetry(settings, current_version, upgraded, upgraded)).isFalse();
        mode(modeBefore);
        assertThat(DseTlsPorts.refusesPlainTextRetry(settings, DSE_DIALECT, unknown, unknown)).isFalse();
    }

    /**
     * DSE_5_1 mode: a connection created while a DSE 5.1 peer was not known yet (its 4.0-style probe on storage_port)
     * requests 11 once the node knows the peer at 11, and is then dialled on ssl_storage_port.
     */
    @Test
    public void aConnectionToADse51PeerKnownSinceMovesToSslStoragePort() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.248:" + DatabaseDescriptor.getStoragePort());
        ServerEncryptionOptions options = encryption(InternodeEncryption.all, false);
        mode(StorageCompatibilityMode.DSE_5_1);
        EndpointMessagingVersions connectionVersions = new EndpointMessagingVersions();
        EndpointMessagingVersions nodeVersions = new EndpointMessagingVersions();
        int unknown = DseDialectVersions.connectionVersion(peer, current_version, connectionVersions, nodeVersions);
        assertThat(unknown).isEqualTo(current_version);
        assertThat(port(peer, options, unknown)).isEqualTo(DatabaseDescriptor.getStoragePort());

        nodeVersions.set(peer, DSE_DIALECT);
        int known = DseDialectVersions.connectionVersion(peer, current_version, connectionVersions, nodeVersions);
        assertThat(known).isEqualTo(DSE_DIALECT);
        assertThat(port(peer, options, known)).isEqualTo(DatabaseDescriptor.getSSLStoragePort());
    }

    private static OutboundConnectionSettings settings(InetAddressAndPort peer, ServerEncryptionOptions encryption)
    {
        OutboundConnectionSettings settings = new OutboundConnectionSettings(peer).withConnectTo(peer);
        return encryption == null ? settings : settings.withEncryption(encryption);
    }

    private static int port(InetAddressAndPort peer, ServerEncryptionOptions encryption, int messagingVersion)
    {
        return DseTlsPorts.withDsePort(settings(peer, encryption), messagingVersion).connectTo().getPort();
    }
}
