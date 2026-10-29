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
import java.util.concurrent.ConcurrentMap;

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
 * Gossip helpers that tell DSE peers apart, in the DSE 6 mode. At messaging version 11 a DSE node and an HCD 1.2 node
 * forced to that version use the same message layouts, but not the same gossip: DSE numbers its application states
 * differently from ordinal 15 on. Gossip states are translated to and from DSE's ordinals only for the peers identified
 * here, by a gossiped DSE {@code NET_VERSION} (256 or more), which is authoritative both ways: one below 256 clears the
 * identification. A peer stored with a DSE 6 release is <em>presumed</em> to be a DSE node ({@link #presume}): the gossip
 * acks sent to it carry no endpoint state until its gossip settles what it is ({@code DseGossipStates.receivedFrom}).
 * The identification is forgotten when the gossiper removes or evicts the endpoint, and it is not persisted.
 */
public final class DsePeers
{
    private static final Logger logger = LoggerFactory.getLogger(DsePeers.class);

    /** The identified DSE peers, with the evidence that identified them first. */
    private static final ConcurrentMap<InetAddressAndPort, String> IDENTIFIED = new ConcurrentHashMap<>();
    /** The peers presumed to be DSE nodes (see the class comment), with the reason. */
    private static final ConcurrentMap<InetAddressAndPort, String> PRESUMED = new ConcurrentHashMap<>();

    private DsePeers()
    {
    }

    /**
     * Records {@code peer} as a DSE 6 node, on the evidence {@code evidence} describes; nothing happens outside DSE 6
     * compatibility mode or when the peer is identified already.
     */
    public static void identify(InetAddressAndPort peer, String evidence)
    {
        if (!DseCompat.enabled())
            return;
        if (IDENTIFIED.putIfAbsent(peer, evidence) == null)
            logger.info("Identified {} as a DSE 6 node ({}): gossip with it uses DSE's application-state ordinals", peer, evidence);
        PRESUMED.remove(peer);
    }

    /**
     * Presumes {@code peer} to be a DSE 6 node, for the reason {@code reason} gives: the gossip acks sent to it carry no
     * endpoint state until it is identified or cleared (see the class comment). Nothing happens outside DSE 6
     * compatibility mode or when the peer is identified already.
     */
    public static void presume(InetAddressAndPort peer, String reason)
    {
        if (!DseCompat.enabled() || IDENTIFIED.containsKey(peer))
            return;
        if (PRESUMED.putIfAbsent(peer, reason) == null)
            logger.debug("Presuming {} to be a DSE 6 node ({}) until its gossip state says: the gossip acks sent to it carry no endpoint state",
                         peer, reason);
    }

    /**
     * Clears the presumption that {@code peer} is a DSE 6 node, for the reason {@code evidence} gives (see the class
     * comment); a record is left alone, and nothing happens outside DSE 6 compatibility mode.
     */
    public static void refutePresumption(InetAddressAndPort peer, String evidence)
    {
        if (!DseCompat.enabled())
            return;
        String presumed = PRESUMED.remove(peer);
        if (presumed != null)
            logger.info("{} is not a DSE 6 node ({}; it was presumed one: {}): gossip with it uses this software's application-state ordinals",
                        peer, evidence, presumed);
    }

    /** Clears the record or the presumption of {@code peer}: gossip says it is not a DSE node. Nothing happens otherwise. */
    private static void notDse(InetAddressAndPort peer, String evidence)
    {
        String previous = IDENTIFIED.remove(peer);
        if (previous != null)
            logger.info("{} is not a DSE 6 node ({}; it was identified by {}): gossip with it uses this software's application-state ordinals",
                        peer, evidence, previous);
        String presumed = PRESUMED.remove(peer);
        if (presumed != null)
            logger.info("{} is not a DSE 6 node ({}; it was presumed one: {}): gossip with it uses this software's application-state ordinals",
                        peer, evidence, presumed);
    }

    /** Forgets {@code peer}: the gossiper removed or evicted it. */
    public static void forget(InetAddressAndPort peer)
    {
        if (!DseCompat.enabled())
            return;
        if (IDENTIFIED.remove(peer) != null)
            logger.debug("Forgot the DSE 6 identification of {}", peer);
        PRESUMED.remove(peer);
    }

    /** True when {@code peer} was identified as a DSE 6 node, in DSE 6 compatibility mode. */
    public static boolean isDse(InetAddressAndPort peer)
    {
        return DseCompat.enabled() && IDENTIFIED.containsKey(peer);
    }

    /**
     * True when {@code peer} is presumed to be a DSE 6 node and not identified as one, in DSE 6 compatibility mode: the
     * gossip acks sent to it carry no endpoint state.
     */
    public static boolean isPresumed(InetAddressAndPort peer)
    {
        return DseCompat.enabled() && PRESUMED.containsKey(peer) && !IDENTIFIED.containsKey(peer);
    }

    /**
     * Records what a gossiped {@code NET_VERSION} of {@code endpoint} says about it (see the class comment): a DSE node
     * for a value of 256 or more, not one for a smaller value; a value that is not a number says nothing. Nothing
     * happens outside DSE 6 compatibility mode.
     */
    public static void fromGossipedNetVersion(InetAddressAndPort endpoint, String netVersion)
    {
        if (!DseCompat.enabled())
            return;
        int version;
        try
        {
            version = Integer.parseInt(netVersion);
        }
        catch (NumberFormatException e)
        {
            return;
        }
        fromGossipedNetVersion(endpoint, version);
    }

    /** As {@link #fromGossipedNetVersion(InetAddressAndPort, String)}, for a value already parsed. */
    public static void fromGossipedNetVersion(InetAddressAndPort endpoint, int version)
    {
        if (!DseCompat.enabled())
            return;
        if (version >= DseCompat.DSE_HANDSHAKE_MIN)
            identify(endpoint, "gossiped NET_VERSION " + version);
        else
            notDse(endpoint, "gossiped NET_VERSION " + version);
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

    /**
     * In DSE 6 compatibility mode, called once at startup, after the wait for gossip to settle: warns when this node
     * knows no DSE 6 peer ({@link #knownAtStartup}), the cue that the mode is no longer needed. A node that skips that
     * wait (its broadcast address is the loopback address, or {@code cassandra.skip_wait_for_gossip_to_settle} is 0)
     * warns on what it knows then: the peers assumed at the dialect, which need no gossip, still keep it quiet. Nothing
     * happens outside the mode or when a DSE 6 peer is known.
     */
    public static void warnIfNoneKnownAtStartup()
    {
        if (!DseCompat.enabled() || !knownAtStartup().isEmpty())
            return;
        logger.warn("No DSE peers found, the switch to storage_compatibility_mode UPGRADING can be made " +
                    "(storage_compatibility_mode {}: no peer speaks the " +
                    "pre-4.0 dialect or gossips a DSE messaging version, and none is known as a DSE 6 node)" +
                    ": once every node runs this software, delete the DSE 6 upgrade marker {} and restart the " +
                    "node with storage_compatibility_mode UPGRADING",
                    DatabaseDescriptor.getStorageCompatibilityMode(), DseUpgradeMarker.path());
    }

    /**
     * The DSE 6 peers this node knows of, in DSE 6 compatibility mode, sorted (empty outside it): the peers presumed or
     * identified as DSE nodes, and the gossip endpoints at a pre-4.0 messaging version (which includes the peers stored
     * with a DSE 6 release, assumed at the dialect at startup) or whose gossip state carries a DSE {@code NET_VERSION},
     * unless they left the ring ({@link #hasLeftTheRing}).
     */
    @VisibleForTesting
    static Set<String> knownAtStartup()
    {
        Set<String> known = new TreeSet<>();
        if (!DseCompat.enabled())
            return known;
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        for (InetAddressAndPort peer : PRESUMED.keySet())
            if (!hasLeftTheRing(Gossiper.instance.getEndpointStateForEndpoint(peer)))
                known.add(peer.getHostAddressAndPort());
        for (InetAddressAndPort peer : IDENTIFIED.keySet())
            if (!hasLeftTheRing(Gossiper.instance.getEndpointStateForEndpoint(peer)))
                known.add(peer.getHostAddressAndPort());
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        for (Map.Entry<InetAddressAndPort, EndpointState> e : Gossiper.instance.endpointStateMap.entrySet())
            if (!e.getKey().equals(self) && !hasLeftTheRing(e.getValue())
                && (gossipedDseVersion(e.getValue()) >= 0 || DseDialectVersions.isPre40(versions, e.getKey())))
                known.add(e.getKey().getHostAddressAndPort());
        return known;
    }

    @VisibleForTesting
    public static void reset()
    {
        IDENTIFIED.clear();
        PRESUMED.clear();
    }
}
