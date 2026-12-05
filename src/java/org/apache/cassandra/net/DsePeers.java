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
import java.util.concurrent.ConcurrentHashMap;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Gossip helpers that tell DSE peers apart, in the DSE 6 mode, where a DSE peer is a peer the node knows at a pre-4.0
 * messaging version ({@link DseDialectVersions#isPre40}) or one gossiping a DSE {@code NET_VERSION}.
 */
public final class DsePeers
{
    private static final Logger logger = LoggerFactory.getLogger(DsePeers.class);
    private static final Set<InetAddressAndPort> WARNED_PRE40 = ConcurrentHashMap.newKeySet();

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
    static int gossipedNetVersion(EndpointState state)
    {
        VersionedValue netVersion = state == null ? null : state.getApplicationState(ApplicationState.NET_VERSION);
        return netVersion == null ? -1 : parseNetVersion(netVersion.value);
    }

    /** A gossiped {@code NET_VERSION}, or -1 when it is not a number. */
    static int parseNetVersion(String value)
    {
        try
        {
            return Integer.parseInt(value);
        }
        catch (NumberFormatException e)
        {
            return -1;
        }
    }

    /** Warns once per peer that gossips a pre-4.0 {@code NET_VERSION} (10 or 11): only DSE 6 peers may be below 4.0. */
    public static void warnIfNotDse6(InetAddressAndPort peer, int netVersion)
    {
        if (netVersion < MessagingService.VERSION_40 && WARNED_PRE40.add(peer))
            logger.warn("Peer {} gossips NET_VERSION {}: it is not a DSE 6 node, the only kind of peer supported below " +
                        "messaging version 4.0 in storage_compatibility_mode {}",
                        peer, netVersion, DatabaseDescriptor.getStorageCompatibilityMode());
    }

    /**
     * In the DSE 6 mode, called once at startup after the wait for gossip to settle: warns when this node knows no DSE
     * peer, the cue that the mode is no longer needed.
     */
    public static void warnIfNoneKnownAtStartup()
    {
        if (DseCompat.enabled() && !knowsDsePeer())
            logger.warn("No DSE peers found, the switch to storage_compatibility_mode UPGRADING can be made " +
                        "(storage_compatibility_mode {}: no peer speaks the pre-4.0 dialect or gossips a DSE messaging version): " +
                        "once every node runs this software, delete the DSE 6 upgrade marker {} and restart the " +
                        "node with storage_compatibility_mode UPGRADING",
                        DatabaseDescriptor.getStorageCompatibilityMode(), DseUpgradeMarker.path());
    }

    /**
     * True when a gossip endpoint that has not left the ring is at the pre-4.0 dialect (which includes the saved peers
     * stored with a DSE 6 release) or gossips a DSE {@code NET_VERSION}.
     */
    @VisibleForTesting
    static boolean knowsDsePeer()
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        for (Map.Entry<InetAddressAndPort, EndpointState> e : Gossiper.instance.endpointStateMap.entrySet())
            if (!e.getKey().equals(self) && !hasLeftTheRing(e.getValue())
                && (gossipedDseVersion(e.getValue()) >= 0 || DseDialectVersions.isPre40(versions, e.getKey())))
                return true;
        return false;
    }
}
