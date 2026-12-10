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

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The peers that announced DSE with a DSE-flagged first message: kept by IP address, moved to the broadcast address a
 * third message names, forgotten on request. Their use by the handshake is asserted in {@link DseDialectVersionsTest}
 * and {@link DseHandshakeTest}, by the TLS ports in {@link DseTlsPortsTest}.
 */
public class AnnouncedDsePeersTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void forgetAll()
    {
        AnnouncedDsePeers.forgetAll();
        Gossiper.instance.clearUnsafe();
    }

    /** An announcement is kept for every port of its address until forgotten. */
    @Test
    public void announcementIsKeptByAddressUntilForgotten() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.230:7000");
        InetAddressAndPort samePeerOtherPort = InetAddressAndPort.getByName("127.0.0.230:7001");
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.231:7000");
        assertThat(AnnouncedDsePeers.announced(peer)).isFalse();
        assertThat(AnnouncedDsePeers.version(peer)).isEqualTo(-1);

        AnnouncedDsePeers.record(peer.getAddress(), DseCompat.DSE_681_VERSION);
        AnnouncedDsePeers.record(peer.getAddress(), DseCompat.DSE_697_VERSION);
        assertThat(AnnouncedDsePeers.announced(samePeerOtherPort)).isTrue();
        assertThat(AnnouncedDsePeers.version(samePeerOtherPort)).isEqualTo(DseCompat.DSE_697_VERSION);
        assertThat(AnnouncedDsePeers.announced(other)).isFalse();

        AnnouncedDsePeers.forget(samePeerOtherPort);
        assertThat(AnnouncedDsePeers.announced(peer)).isFalse();
        assertThat(AnnouncedDsePeers.version(peer)).isEqualTo(-1);
    }

    /**
     * Rekeying moves the announcement of the source address to the broadcast address, and leaves it in place when the
     * two are the same; a source without one moves nothing.
     */
    @Test
    public void rekeyMovesTheAnnouncementToTheBroadcastAddress() throws Exception
    {
        InetAddressAndPort source = InetAddressAndPort.getByName("127.0.0.232:7000");
        InetAddressAndPort broadcast = InetAddressAndPort.getByName("127.0.0.233:7000");
        InetAddressAndPort silent = InetAddressAndPort.getByName("127.0.0.234:7000");
        AnnouncedDsePeers.record(source.getAddress(), DseCompat.DSE_681_VERSION);

        AnnouncedDsePeers.rekey(source.getAddress(), source);
        assertThat(AnnouncedDsePeers.version(source)).isEqualTo(DseCompat.DSE_681_VERSION);

        AnnouncedDsePeers.rekey(source.getAddress(), broadcast);
        assertThat(AnnouncedDsePeers.announced(source)).isFalse();
        assertThat(AnnouncedDsePeers.version(broadcast)).isEqualTo(DseCompat.DSE_681_VERSION);

        AnnouncedDsePeers.rekey(silent.getAddress(), broadcast);
        assertThat(AnnouncedDsePeers.version(broadcast)).isEqualTo(DseCompat.DSE_681_VERSION);
    }

    /**
     * A third message naming a peer the gossiper has just removed, or a first message from that peer's address, records
     * no announcement for it.
     */
    @Test
    public void nothingIsRecordedForARemovedPeer() throws Exception
    {
        InetAddressAndPort source = InetAddressAndPort.getByName("127.0.0.235:7000");
        InetAddressAndPort removed = InetAddressAndPort.getByName("127.0.0.236"); // at the storage port
        AnnouncedDsePeers.record(source.getAddress(), DseCompat.DSE_681_VERSION);
        Gossiper.instance.replacementQuarantine(removed);

        AnnouncedDsePeers.rekey(source.getAddress(), removed);
        assertThat(AnnouncedDsePeers.announced(source)).isFalse();
        assertThat(AnnouncedDsePeers.announced(removed)).isFalse();

        AnnouncedDsePeers.record(removed.getAddress(), DseCompat.DSE_681_VERSION);
        assertThat(AnnouncedDsePeers.announced(removed)).isFalse();
    }

    /** An endpoint removed at a port other than the storage port quarantines its whole address, as forgetting does. */
    @Test
    public void nothingIsRecordedForAnAddressRemovedAtAnotherPort() throws Exception
    {
        InetAddressAndPort removed = InetAddressAndPort.getByName("127.0.0.237:7001");
        assertThat(removed.getPort()).isNotEqualTo(DatabaseDescriptor.getStoragePort());
        Gossiper.instance.replacementQuarantine(removed);

        AnnouncedDsePeers.record(removed.getAddress(), DseCompat.DSE_681_VERSION);
        assertThat(AnnouncedDsePeers.announced(removed)).isFalse();

        InetAddressAndPort source = InetAddressAndPort.getByName("127.0.0.238");
        AnnouncedDsePeers.record(source.getAddress(), DseCompat.DSE_681_VERSION);
        assertThat(AnnouncedDsePeers.announced(source)).isTrue();
        AnnouncedDsePeers.rekey(source.getAddress(), InetAddressAndPort.getByAddress(removed.getAddress()));
        assertThat(AnnouncedDsePeers.announced(source)).isFalse();
        assertThat(AnnouncedDsePeers.announced(removed)).isFalse();

        // recorded again once the quarantine is over
        Gossiper.instance.clearUnsafe();
        AnnouncedDsePeers.record(removed.getAddress(), DseCompat.DSE_681_VERSION);
        assertThat(AnnouncedDsePeers.version(removed)).isEqualTo(DseCompat.DSE_681_VERSION);
    }

    /** An announcement is logged at DEBUG when the DSE version recorded for its address changes. */
    @Test
    public void announcementIsLoggedWhenItsVersionChanges() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.228:7000");
        Logger announcedLogger = (Logger) LoggerFactory.getLogger(AnnouncedDsePeers.class);
        Level levelBefore = announcedLogger.getLevel();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        announcedLogger.addAppender(appender);
        announcedLogger.setLevel(Level.DEBUG);
        try
        {
            AnnouncedDsePeers.record(peer.getAddress(), DseCompat.DSE_681_VERSION);
            AnnouncedDsePeers.record(peer.getAddress(), DseCompat.DSE_681_VERSION);
            AnnouncedDsePeers.record(peer.getAddress(), DseCompat.DSE_697_VERSION);
            assertThat(appender.list).filteredOn(e -> e.getFormattedMessage().contains("DSE-flagged first message"))
                                     .extracting(ILoggingEvent::getFormattedMessage)
                                     .containsExactly(announcedLine(DseCompat.DSE_681_VERSION),
                                                      announcedLine(DseCompat.DSE_697_VERSION));
        }
        finally
        {
            announcedLogger.detachAppender(appender);
            announcedLogger.setLevel(levelBefore);
        }
    }

    private static String announcedLine(int version)
    {
        return "DSE 6 compatibility mode: 127.0.0.228 sent a DSE-flagged first message at DSE messaging version " +
               version + "; used for the TLS port of that address and to record it at the dialect while its " +
               "gossip names no DSE version";
    }
}
