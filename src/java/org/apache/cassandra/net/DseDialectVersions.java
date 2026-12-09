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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.IPeerInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.utils.NoSpamLogger;

import static org.apache.cassandra.net.MessagingService.VERSION_40;

/**
 * DSE 6 compatibility mode: the messaging version a connection to a peer starts with. DSE logs an error when it gets
 * the 4.0-style first message, so the saved peers stored with a DSE 6 release
 * ({@link DseCompat#isDse6ReleaseVersion}) are assumed at the pre-4.0 dialect (11) before any connection.
 * <p>
 * A stale release (a peer upgraded meanwhile) only lasts until the peer gossips or handshakes at 4.0 or later
 * ({@link #versionRaised}, {@link #connectionVersion}, {@link #supersededDialect}); a node rolled back to DSE is
 * recorded at the dialect when it answers in it ({@link #answeredInTheDialect}), or by a DSE-flagged first message
 * from its address ({@link #flaggedFirstMessage}). Outside the mode, the 12 a peer still in it gossips does not lower a
 * negotiated version ({@link #isPublishedVersionOfDseModePeer}).
 */
public final class DseDialectVersions
{
    private static final Logger logger = LoggerFactory.getLogger(DseDialectVersions.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.MINUTES);

    /**
     * The DSE messaging version of the last DSE-flagged first handshake message from each address, until a 4.0-style
     * handshake from that address. DSE 6.8.65 gives the socket of that message up when answered 11 and reconnects with
     * a plain first message at 11 ({@link #requestedVersion}); the version tells the port its release listens on with
     * TLS ({@link DseTlsPorts#listensTlsOnStoragePort}) while its gossip state is a stale one, as after a rollback to
     * DSE. Recorded under the socket's source address and moved to the broadcast address of a third message from it.
     */
    private static final ConcurrentMap<InetAddress, Integer> FLAGGED_FIRST_MESSAGES = new ConcurrentHashMap<>();

    private DseDialectVersions()
    {
    }

    /**
     * In the DSE 6 mode, assumes the dialect for every saved peer whose stored release is a DSE 6 one, unless
     * {@code versions} knows it already; called when the node is about to listen, before any connection to a peer.
     * A failure to read the saved peers is logged: the peers not seeded get the 4.0-style probe.
     */
    public static void seedFromSavedPeers(EndpointMessagingVersions versions)
    {
        if (!DseCompat.enabled())
            return;
        List<InetAddressAndPort> seeded = new ArrayList<>();
        try
        {
            for (IPeerInfo peer : (Iterable<IPeerInfo>) Nodes.peers().get()::iterator)
            {
                InetAddressAndPort address = peer.getPeerAddressAndPort();
                if (address != null && DseCompat.isDse6ReleaseVersion(peer.getReleaseVersion())
                    && versions.assume(address, DseCompat.DSE_DIALECT))
                    seeded.add(address);
            }
        }
        catch (RuntimeException e)
        {
            logger.warn("DSE 6 compatibility mode: could not read the saved peers; " +
                        "connecting to each peer with the 4.0-style handshake first", e);
        }
        if (!seeded.isEmpty())
            logger.info("DSE 6 compatibility mode: connecting to the DSE 6 peers {} with the pre-4.0 handshake",
                        seeded);
    }

    /** True when {@code versions} knows {@code peer} at the pre-4.0 dialect (or at a DSE version, which maps to it). */
    public static boolean isPre40(EndpointMessagingVersions versions, InetAddressAndPort peer)
    {
        Integer raw = versions.getRawIfKnown(peer);
        return raw != null && DseCompat.dialectFor(raw) < VERSION_40;
    }

    /**
     * The version, capped at the current one, at which {@code versions} knows {@code peer} when it is 4.0 or later; -1
     * when it does not know the peer, or knows it at the dialect or at a DSE version.
     */
    private static int version40OrLater(EndpointMessagingVersions versions, InetAddressAndPort peer)
    {
        Integer raw = versions.getRawIfKnown(peer);
        // a raw DSE version (256 or more) is the dialect, not a version above the current one
        if (raw == null || DseCompat.dialectFor(raw) < VERSION_40)
            return -1;
        return Math.min(raw, MessagingService.current_version);
    }

    /**
     * In the DSE 6 mode, records the {@code NET_VERSION} {@code value} that {@code peer} gossips: a DSE version as the
     * dialect; 12, which a node of this software gossips for DSE's sake, never lowers a version a handshake negotiated
     * (schema pulls, read digests and hints rely on it); a value that is not a messaging version (not a number, or
     * negative) is ignored.
     */
    public static void recordGossipedNetVersion(InetAddressAndPort peer, String value)
    {
        int version = DsePeers.parseNetVersion(value);
        if (version < 0)
        {
            logger.warn("Ignoring the NET_VERSION '{}' gossiped by {}: not a messaging version", value, peer);
            return;
        }
        DsePeers.warnIfNotDse6(peer, version);
        version = DseCompat.dialectFor(version);
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        boolean wasPre40;
        // under the lock of recordHandshakeVersion, which reads the gossip state this version was stored in
        synchronized (versions)
        {
            Integer negotiated = versions.getRawIfKnown(peer);
            if (version == DseCompat.NET_VERSION_PUBLISHED && negotiated != null && negotiated > version)
                return;
            wasPre40 = isPre40(versions, peer);
            versions.set(peer, version);
        }
        versionRaised(peer, wasPre40, version);
    }

    /**
     * Outside the DSE 6 mode, whether {@code version} is the 12 that {@code peer} gossips as a node still in DSE_6_8
     * or DSE_6_9, which gossips {@code DSE_GOSSIP_STATE} (at {@code X_11_PADDING}) while the nodes leave the mode: a
     * higher version a handshake negotiated with it is then kept ({@link EndpointMessagingVersions#setUnlessHigher}).
     */
    public static boolean isPublishedVersionOfDseModePeer(InetAddressAndPort peer, int version)
    {
        if (version != DseCompat.NET_VERSION_PUBLISHED)
            return false;
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(peer);
        return state != null && state.getApplicationState(ApplicationState.X_11_PADDING) != null;
    }

    /**
     * Records that a DSE-flagged first handshake message carrying {@code dseMessagingVersion} came from
     * {@code address}; logged at DEBUG when the recorded version changes.
     */
    static void flaggedFirstMessage(InetAddress address, int dseMessagingVersion)
    {
        Integer previous = FLAGGED_FIRST_MESSAGES.put(address, dseMessagingVersion);
        if (previous == null || previous != dseMessagingVersion)
            logger.debug("DSE 6 compatibility mode: {} sent a DSE-flagged first message at DSE messaging version {}; " +
                         "used for the TLS port of that address and to record it at the dialect while its gossip " +
                         "names no DSE version",
                         address.getHostAddress(), dseMessagingVersion);
    }

    /**
     * Forgets what is kept about {@code endpoint} when the gossiper removes it: the pre-4.0 warning of DsePeers, and the
     * DSE-flagged first message of its address. The messages are kept by IP address, so this also forgets that of
     * another node on the same address at another port.
     */
    public static void forgetRemovedEndpoint(InetAddressAndPort endpoint)
    {
        DsePeers.forgetPre40Warning(endpoint);
        FLAGGED_FIRST_MESSAGES.remove(endpoint.getAddress());
    }

    /**
     * Moves the DSE-flagged first message recorded for {@code source}, the address a pre-4.0 connection comes from, to
     * the address of {@code peer}, which its third message names: a node may connect from an address other than its
     * broadcast address (as with {@code Ec2MultiRegionSnitch} within a region).
     */
    static void moveFlaggedFirstMessage(InetAddress source, InetAddressAndPort peer)
    {
        if (source.equals(peer.getAddress()))
            return;
        Integer version = FLAGGED_FIRST_MESSAGES.remove(source);
        if (version != null)
            FLAGGED_FIRST_MESSAGES.put(peer.getAddress(), version);
    }

    /** The DSE messaging version of the last DSE-flagged first message from {@code peer}'s address, or -1. */
    static int flaggedDseVersion(InetAddressAndPort peer)
    {
        Integer version = FLAGGED_FIRST_MESSAGES.get(peer.getAddress());
        return version == null ? -1 : version;
    }

    /**
     * The version a pre-4.0 first message from {@code peer} counts as: DSE-flagged ({@link DseCompat#DSE_VERSION_BYTE})
     * for a plain one at 11 when a DSE-flagged one came from the peer's address, as DSE 6.8.65 reconnects; else
     * {@code requestedVersion}.
     */
    private static int requestedVersion(InetAddressAndPort peer, int requestedVersion)
    {
        return requestedVersion == DseCompat.DSE_DIALECT && FLAGGED_FIRST_MESSAGES.containsKey(peer.getAddress())
               ? DseCompat.DSE_VERSION_BYTE
               : requestedVersion;
    }

    @VisibleForTesting
    static void forgetFlaggedFirstMessages()
    {
        FLAGGED_FIRST_MESSAGES.clear();
    }

    /**
     * Records the version an inbound handshake settled on, then calls {@link #versionRaised}, except for a pre-4.0
     * handshake from a peer gossiping that it runs this software: it had a stale version of this node. A first message
     * only DSE sends is recorded whatever gossip says: the peer was rolled back to DSE. DSE 6.8.65 sends no third
     * message after such a first message but reconnects with a plain one at 11, which counts as the flagged one when it
     * comes from the same address ({@link #requestedVersion}). A 4.0-style handshake forgets the flagged one.
     *
     * @param requestedVersion the version the peer's first message requested
     */
    static void recordHandshakeVersion(InetAddressAndPort peer, int version, int requestedVersion)
    {
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        if (version >= VERSION_40)
            FLAGGED_FIRST_MESSAGES.remove(peer.getAddress());
        int requested = version < VERSION_40 ? requestedVersion(peer, requestedVersion) : requestedVersion;
        boolean keep;
        boolean wasPre40 = false;
        Integer kept = null;
        synchronized (versions)
        {
            // a 4.0-style first message also carries 12 in its legacy byte (acceptVersions.min of a node without the
            // mode): only a pre-4.0 handshake, at the dialect, can be one only DSE sends
            boolean onlyDseSendsIt = version < VERSION_40
                                     && (requested == DseCompat.DSE_VERSION_BYTE
                                         || requested == DseCompat.NET_VERSION_PUBLISHED);
            // a NET_VERSION of 12 or more but not a DSE one (256 or more) shows a node of this software
            int gossiped = DsePeers.gossipedNetVersion(Gossiper.instance.getEndpointStateForEndpoint(peer));
            keep = version < VERSION_40 && !onlyDseSendsIt
                   && gossiped >= VERSION_40 && gossiped < DseCompat.DSE_HANDSHAKE_MIN;
            if (keep)
            {
                kept = versions.getRawIfKnown(peer);
            }
            else
            {
                // set returns the new version for a peer it did not know: below 4.0 versionRaised ignores it
                int previousVersion = versions.set(peer, version);
                wasPre40 = DseCompat.dialectFor(previousVersion) < VERSION_40;
            }
        }
        if (keep)
        {
            // logged outside the lock, at most one such line a minute whatever the peer: every connection type of
            // such a peer reconnects this way
            noSpamLogger.info("DSE 6 compatibility mode: keeping {} for {}, which gossips a version of 4.0 or later",
                              kept == null ? "no version" : "version " + kept, peer);
            return;
        }
        versionRaised(peer, wasPre40, version);
    }

    /**
     * When the node's version of {@code peer} rose from the dialect to 4.0 or later, closes its established connections
     * (keeping their queued messages) so that they reconnect with the 4.0-style handshake; one being made is handled by
     * {@link #supersededDialect}.
     */
    static void versionRaised(InetAddressAndPort peer, boolean wasPre40, int version)
    {
        if (!wasPre40 || version < VERSION_40)
            return;
        logger.info("DSE 6 compatibility mode: {} is at messaging version {}; " +
                    "reconnecting with the 4.0-style handshake", peer, version);
        MessagingService.instance().interruptOutbound(peer);
    }

    /**
     * The version an outbound connection to {@code peer} requests: its own copy's ({@code connectionVersions}),
     * corrected to the node's ({@code nodeVersions}) when only one of the two has the dialect, so that a peer upgraded
     * meanwhile gets the 4.0-style handshake and a peer that answered another connection type in the dialect is not
     * probed again.
     */
    static int connectionVersion(InetAddressAndPort peer, int connectionVersion,
                                 EndpointMessagingVersions connectionVersions, EndpointMessagingVersions nodeVersions)
    {
        if (connectionVersions == nodeVersions)
            return connectionVersion;
        if (connectionVersion >= VERSION_40)
        {
            if (!isPre40(nodeVersions, peer))
                return connectionVersion;
            logger.debug("DSE 6 compatibility mode: {} is at the pre-4.0 dialect; " +
                         "connecting to it with the pre-4.0 handshake", peer);
            connectionVersions.set(peer, DseCompat.DSE_DIALECT);
            return DseCompat.DSE_DIALECT;
        }
        int nodeVersion = version40OrLater(nodeVersions, peer);
        if (nodeVersion < 0)
            return connectionVersion;
        logger.debug("DSE 6 compatibility mode: {} is at messaging version {}; connecting with the 4.0-style handshake",
                     peer, nodeVersion);
        connectionVersions.set(peer, nodeVersion);
        return nodeVersion;
    }

    /**
     * True when an outbound handshake with {@code peer} completed at the dialect while the node knows the peer at 4.0
     * or later (the version rose meanwhile): the connection is made again with the 4.0-style handshake.
     */
    static boolean supersededDialect(InetAddressAndPort peer, int negotiatedVersion,
                                     EndpointMessagingVersions nodeVersions)
    {
        if (negotiatedVersion >= VERSION_40)
            return false;
        int nodeVersion = version40OrLater(nodeVersions, peer);
        if (nodeVersion < 0)
            return false;
        logger.info("DSE 6 compatibility mode: {} is at messaging version {} now; remaking the connection made in " +
                    "the dialect", peer, nodeVersion);
        return true;
    }

    /**
     * Records {@code version} for a {@code peer} that answered the 4.0-style first message in the dialect, so that no
     * connection probes it again while its stale gossip state shows 12 or more.
     */
    static void answeredInTheDialect(InetAddressAndPort peer, int version)
    {
        MessagingService.instance().versions.set(peer, version);
    }
}
