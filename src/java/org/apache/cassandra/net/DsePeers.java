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

import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;

/**
 * Gossip helpers that tell DSE peers apart, in the DSE 6 mode, where a DSE peer is a peer the node knows at a pre-4.0
 * messaging version ({@link DseDialectVersions#isPre40}) or one gossiping a DSE {@code NET_VERSION}.
 */
public final class DsePeers
{
    private DsePeers()
    {
    }

    /**
     * True when the gossip state of a node says it left the ring: decommissioned ({@code LEFT}) or removed
     * ({@code REMOVED_TOKEN}). Such a node stays in gossip for days, and a DSE node gone that way is no longer a DSE
     * peer. A node that is only down, hibernating (being replaced) or whose removal is still streaming
     * ({@code REMOVING_TOKEN}) still is one. Used by {@code nodetool compatstatus}; a null state has not left.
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
        if (netVersion == null)
            return -1;
        try
        {
            return Integer.parseInt(netVersion.value);
        }
        catch (NumberFormatException e)
        {
            return -1;
        }
    }
}
