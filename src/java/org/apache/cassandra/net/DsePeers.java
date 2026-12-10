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

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Gossip helpers that tell DSE peers apart, where a DSE peer is a peer whose recorded messaging version, or gossiped
 * {@code NET_VERSION}, passes {@link #isDseVersion}.
 */
public final class DsePeers
{
    private static final Logger logger = LoggerFactory.getLogger(DsePeers.class);
    private static final Set<InetAddressAndPort> WARNED_PRE40 = ConcurrentHashMap.newKeySet();

    /** The {@code dse_version} entry of the JSON DSE gossips as {@code DSE_GOSSIP_STATE}. */
    private static final Pattern DSE_VERSION_IN_GOSSIP_STATE = Pattern.compile("\"dse_version\"\\s*:\\s*\"([^\"]+)\"");

    private DsePeers()
    {
    }

    /**
     * True when a node's gossip state says it was decommissioned ({@code LEFT}) or removed ({@code REMOVED_TOKEN}):
     * it stays in gossip for days but is not a DSE peer any more. False for a null state.
     */
    public static boolean hasLeftTheRing(EndpointState state)
    {
        String status = Gossiper.getGossipStatus(state);
        return VersionedValue.STATUS_LEFT.equals(status) || VersionedValue.REMOVED_TOKEN.equals(status);
    }

    /** DSE's own messaging version (256 or more) a node gossips as its {@code NET_VERSION}, or -1. */
    public static int gossipedDseVersion(EndpointState state)
    {
        int version = gossipedNetVersion(state);
        return version >= DseCompat.DSE_HANDSHAKE_MIN ? version : -1;
    }

    /** The {@code NET_VERSION} a node gossips, or -1 when the state is null or has none or one that is not a number. */
    public static int gossipedNetVersion(EndpointState state)
    {
        VersionedValue netVersion = state == null ? null : state.getApplicationState(ApplicationState.NET_VERSION);
        return netVersion == null ? -1 : parseNetVersion(netVersion.value);
    }

    /**
     * True when {@code state} gossips the {@code NET_VERSION} of a DSE peer whose version may not be recorded yet: in a
     * DSE mode only DSE 6's own (256 or more), since a node at the pre-4.0 dialect that is not DSE gossips 10 or 11
     * too; without one any that passes {@link #isDseVersion}.
     */
    static boolean gossipsDseVersion(EndpointState state)
    {
        if (DseCompat.enabled())
            return gossipedDseVersion(state) >= 0;
        int version = gossipedNetVersion(state);
        return version >= 0 && isDseVersion(version, state);
    }

    /**
     * True for a recorded messaging version, or a gossiped {@code NET_VERSION}, of a DSE peer whose gossip state is
     * {@code state}: in a DSE mode one below 4.0 (DSE 6's own maps to the dialect); without one DSE 6's own (256 or
     * more), or 10 or 11 when {@code state} shows a DSE 5.1 release ({@link #gossipsDse51Release}), since a node of
     * this software started with {@code -Dds.current_messaging_version} at 10 or 11 gossips that value.
     */
    public static boolean isDseVersion(int version, @Nullable EndpointState state)
    {
        if (DseCompat.enabled())
            return DseCompat.dialectFor(version) < MessagingService.VERSION_40;
        if (version >= DseCompat.DSE_HANDSHAKE_MIN)
            return true;
        return (version == MessagingService.VERSION_30 || version == MessagingService.VERSION_3014)
               && gossipsDse51Release(state);
    }

    /**
     * True when {@code state} shows a DSE 5.1 release: a {@code RELEASE_VERSION}
     * ({@link DseCompat#isDse51ReleaseVersion}) or a {@code dse_version} ({@link DseCompat#isDse51DseVersion}) of
     * DSE 5.1; false for a null state.
     */
    static boolean gossipsDse51Release(@Nullable EndpointState state)
    {
        if (state == null)
            return false;
        VersionedValue release = state.getApplicationState(ApplicationState.RELEASE_VERSION);
        return (release != null && DseCompat.isDse51ReleaseVersion(parseRelease(release.value)))
               || DseCompat.isDse51DseVersion(gossipedDseRelease(state));
    }

    @Nullable
    private static CassandraVersion parseRelease(String release)
    {
        try
        {
            return new CassandraVersion(release);
        }
        catch (IllegalArgumentException e)
        {
            return null;
        }
    }

    /**
     * The {@code dse_version} of the {@code DSE_GOSSIP_STATE} a DSE node gossips at the ordinal of this software's
     * {@code X_11_PADDING}, or null when the state is null or carries none.
     */
    @Nullable
    public static String gossipedDseRelease(@Nullable EndpointState state)
    {
        VersionedValue dseState = state == null ? null : state.getApplicationState(ApplicationState.X_11_PADDING);
        if (dseState == null)
            return null;
        Matcher dseVersion = DSE_VERSION_IN_GOSSIP_STATE.matcher(dseState.value);
        return dseVersion.find() ? dseVersion.group(1) : null;
    }

    /** A gossiped {@code NET_VERSION}, or -1 when it is not a number of 0 or more. */
    static int parseNetVersion(String value)
    {
        try
        {
            return Math.max(-1, Integer.parseInt(value));
        }
        catch (NumberFormatException e)
        {
            return -1;
        }
    }

    /** In the DSE 6 mode, warns once per peer gossiping a pre-4.0 {@code NET_VERSION}: only DSE 6 peers may be. */
    static void warnIfNotDse6(InetAddressAndPort peer, int netVersion)
    {
        if (DseCompat.isDse6() && netVersion < MessagingService.VERSION_40 && WARNED_PRE40.add(peer))
            logger.warn("Peer {} gossips NET_VERSION {}: it is not a DSE 6 node, the only kind of peer " +
                        "supported below messaging version 4.0 in storage_compatibility_mode {}",
                        peer, netVersion, DatabaseDescriptor.getStorageCompatibilityMode());
    }

    /** Forgets that {@code peer} was warned about by {@link #warnIfNotDse6}: if it comes back, it is warned once again. */
    static void forgetPre40Warning(InetAddressAndPort peer)
    {
        WARNED_PRE40.remove(peer);
    }

    /** In a DSE mode, at startup after gossip settles: warns when no DSE peer is known, as the mode may end. */
    public static void warnIfNoneKnownAtStartup()
    {
        if (DseCompat.enabled() && knownDsePeers().isEmpty())
            logger.warn("No DSE peers found: once every node runs this software, delete the DSE upgrade marker {} " +
                        "and restart the node with storage_compatibility_mode UPGRADING", DseUpgradeMarker.path());
    }

    /**
     * The DSE peers this node knows, sorted: those at a version of a DSE peer ({@link #isDseVersion}; in a DSE mode a
     * DSE peer that is down is seeded at the pre-4.0 dialect from its stored release) and those gossiping one
     * ({@link #gossipsDseVersion}), unless they left the ring. None in a tool.
     */
    public static Set<InetAddressAndPort> knownDsePeers()
    {
        Set<InetAddressAndPort> peers = new TreeSet<>();
        // reading the versions would create the messaging service
        if (DatabaseDescriptor.isClientOrToolInitialized())
            return peers;
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        for (InetAddressAndPort peer : versions.endpoints())
        {
            Integer version = versions.getRawIfKnown(peer);
            if (version != null && isDseVersion(version, Gossiper.instance.getEndpointStateForEndpoint(peer)))
                peers.add(peer);
        }
        for (Map.Entry<InetAddressAndPort, EndpointState> e : Gossiper.instance.endpointStateMap.entrySet())
            if (gossipsDseVersion(e.getValue()))
                peers.add(e.getKey());
        peers.remove(FBUtilities.getBroadcastAddressAndPort());
        peers.removeIf(peer -> hasLeftTheRing(Gossiper.instance.getEndpointStateForEndpoint(peer)));
        return peers;
    }
}
