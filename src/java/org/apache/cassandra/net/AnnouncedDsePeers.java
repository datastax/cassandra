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

import java.net.InetAddress;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;

/**
 * DSE 6 compatibility mode: the peers that announced themselves as DSE with a DSE-flagged first handshake message, and
 * the DSE messaging version they announced, kept by IP address. DSE 6.8.65 closes the socket of that message once
 * answered and reconnects with a plain pre-4.0 first message, which alone could also come from a node of this software
 * with a stale view of this node; the announcement says it is DSE. It matters when this node's information about the
 * peer is stale, as after a rollback to DSE, when gossip still says the peer runs this software: the peer is recorded
 * at the dialect ({@link DseDialectVersions#recordHandshakeVersion}) and dialled on the port its release listens on
 * with TLS ({@link DseTlsPorts#listensTlsOnStoragePort}).
 */
final class AnnouncedDsePeers
{
    private static final Logger logger = LoggerFactory.getLogger(AnnouncedDsePeers.class);

    private static final ConcurrentMap<InetAddress, Integer> ANNOUNCED = new ConcurrentHashMap<>();

    private AnnouncedDsePeers()
    {
    }

    /**
     * Records that {@code source} announced DSE messaging version {@code dseVersion}; done before the peer is answered,
     * as it reconnects at once. Ignored while the gossiper quarantines a removed endpoint at that address. Logged at
     * DEBUG when the recorded version changes.
     */
    static void record(InetAddress source, int dseVersion)
    {
        if (recordUnlessRemoved(source, dseVersion))
            logger.debug("DSE 6 compatibility mode: {} sent a DSE-flagged first message at DSE messaging version {}; " +
                         "used for the TLS port of that address and to record it at the dialect while its gossip " +
                         "names no DSE version",
                         source.getHostAddress(), dseVersion);
    }

    /**
     * Moves the announcement recorded for {@code source}, the address a pre-4.0 connection comes from, to the address
     * of {@code peer}, the broadcast address its third message names: a node may connect from another address (as
     * with {@code Ec2MultiRegionSnitch} within a region).
     */
    static void rekey(InetAddress source, InetAddressAndPort peer)
    {
        if (source.equals(peer.getAddress()))
            return;
        Integer version = ANNOUNCED.remove(source);
        if (version != null)
            recordUnlessRemoved(peer.getAddress(), version);
    }

    /**
     * Records {@code version} at {@code address} unless the gossiper has just removed an endpoint at that address, at
     * any port, as {@link #forget} forgets every port; returns whether that changed the recorded version. The gossiper
     * quarantines a removed peer before it forgets its announcement, and the check runs in the same {@code compute} as
     * the record, so a handshake in flight during the removal brings nothing back.
     */
    private static boolean recordUnlessRemoved(InetAddress address, int version)
    {
        boolean[] changed = { false };
        ANNOUNCED.compute(address, (key, current) -> {
            if (Gossiper.instance.inJustRemovedAddresses(address))
                return current;
            changed[0] = current == null || current != version;
            return version;
        });
        return changed[0];
    }

    /** Whether {@code peer}'s address announced DSE. */
    static boolean announced(InetAddressAndPort peer)
    {
        return ANNOUNCED.containsKey(peer.getAddress());
    }

    /** The DSE messaging version {@code peer}'s address last announced, or -1. */
    static int version(InetAddressAndPort peer)
    {
        Integer version = ANNOUNCED.get(peer.getAddress());
        return version == null ? -1 : version;
    }

    /**
     * Forgets the announcement of {@code peer}'s address: the peer handshook as a node of this software (4.0 or later)
     * or left the ring. Also forgets that of another node on the same address at another port.
     */
    static void forget(InetAddressAndPort peer)
    {
        ANNOUNCED.remove(peer.getAddress());
    }

    @VisibleForTesting
    static void forgetAll()
    {
        ANNOUNCED.clear();
    }
}
