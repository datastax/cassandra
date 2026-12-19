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

import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.GossipDigestAck2;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * Gossip helpers that tell DSE peers apart, where a DSE peer is a peer whose recorded messaging version, or gossiped
 * {@code NET_VERSION}, passes {@link #isDseVersion}; in a DSE mode, DSE's own {@code NET_VERSION} counts only from a
 * peer that does not gossip another release than DSE 6's ({@link #gossipedDseVersion}).
 */
public final class DsePeers
{
    private static final Logger logger = LoggerFactory.getLogger(DsePeers.class);
    private static final Set<InetAddressAndPort> WARNED_PRE40 = ConcurrentHashMap.newKeySet();
    /** Set when a draining node is about to send a DSE version: from then on it makes no pre-4.0 handshake. */
    private static volatile boolean refusingPre40Handshakes;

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

    /**
     * DSE's own messaging version (256 or more) a node gossips as its {@code NET_VERSION}, or -1; -1 too when the node
     * gossips a release that is not DSE 6's ({@link #gossipsNonDse6Release}): a node of this software that drains in
     * the DSE 6 mode sends a DSE version to its DSE peers ({@link #sendDseVersionBeforeShutdown}), not to nodes of
     * this software.
     */
    public static int gossipedDseVersion(EndpointState state)
    {
        int version = gossipedNetVersion(state);
        return version >= DseCompat.DSE_HANDSHAKE_MIN && !gossipsNonDse6Release(state) ? version : -1;
    }

    /**
     * True when {@code state} gossips a {@code RELEASE_VERSION} that is not the release of a DSE 6 node
     * ({@link DseCompat#isDse6ReleaseVersion}), such as this software's, or one that does not parse; false without
     * one (a peer whose release did not reach this node yet).
     */
    static boolean gossipsNonDse6Release(@Nullable EndpointState state)
    {
        VersionedValue release = state == null ? null : state.getApplicationState(ApplicationState.RELEASE_VERSION);
        return release != null && !DseCompat.isDse6ReleaseVersion(parseRelease(release.value));
    }

    /**
     * The other live DSE nodes, those that left the ring excepted, with the DSE messaging version each gossips
     * ({@link #gossipedDseVersion}).
     */
    private static Map<InetAddressAndPort, Integer> liveDsePeers()
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Map<InetAddressAndPort, Integer> peers = new TreeMap<>();
        for (Map.Entry<InetAddressAndPort, EndpointState> e : Gossiper.instance.endpointStateMap.entrySet())
        {
            int version = gossipedDseVersion(e.getValue());
            if (version >= 0 && e.getValue().isAlive() && !e.getKey().equals(self) && !hasLeftTheRing(e.getValue()))
                peers.put(e.getKey(), version);
        }
        return peers;
    }

    /** The DSE peers this node knows ({@link #knownDsePeers}) that are down or have no gossip state. */
    private static Set<InetAddressAndPort> downDsePeers()
    {
        Set<InetAddressAndPort> down = knownDsePeers();
        down.removeIf(peer -> {
            EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(peer);
            return state != null && state.isAlive();
        });
        return down;
    }

    /**
     * The lowest DSE messaging version that the other live DSE nodes gossip ({@link #liveDsePeers}), or -1 when none
     * does. The DSE nodes all run one release during an upgrade, so the lowest version is theirs.
     */
    @VisibleForTesting
    static int lowestGossipedDseVersion()
    {
        return lowest(liveDsePeers().values());
    }

    /** The lowest of the given messaging versions, or -1 when there is none. */
    private static int lowest(Collection<Integer> versions)
    {
        int lowest = -1;
        for (int version : versions)
            if (lowest < 0 || version < lowest)
                lowest = version;
        return lowest;
    }

    /**
     * {@link #sendDseVersionBeforeShutdown(long)}, waiting for the answers as long as an {@code ECHO_REQ} lives (the
     * request timeout), in the DSE 6 mode only. Failures are logged, not thrown: the drain goes on.
     */
    public static void sendDseVersionBeforeShutdown()
    {
        if (!DseCompat.isDse6())
            return;
        try
        {
            sendDseVersionBeforeShutdown(TimeUnit.NANOSECONDS.toMillis(Verb.ECHO_REQ.expiresAfterNanos()));
        }
        catch (RuntimeException e)
        {
            logger.warn("Could not send a DSE NET_VERSION to the DSE peers before the shutdown; the drain goes on", e);
        }
    }

    /**
     * In the DSE 6 mode, before a drain announces the shutdown: sets as this node's {@code NET_VERSION} the lowest DSE
     * version the live DSE peers gossip ({@link #lowestGossipedDseVersion}), sends that state, with this node's
     * heartbeat and any later state, straight to each of them as a {@code GOSSIP_DIGEST_ACK2}, followed by an
     * {@code ECHO_REQ} on the same connection, and waits up to {@code timeoutMillis} for their answers. DSE applies an
     * ACK2 without a gossip round of its own and handles the messages of one connection in order on its single gossip
     * thread, so an answer means that the peer took the version before the shutdown is announced. Only the new states
     * are sent: DSE fires its listeners for every state it receives, and would handle this node's other states, its
     * STATUS among them, as new ({@code DseGossipStates#sendsAllOwnStates}). A state the peer missed before is not sent
     * again, which does not matter once this gossip generation ends.
     * <p>
     * A DSE node keeps the messaging version of a peer while the peer is down, and dials it at that version when it
     * comes back; once it has the shutdown announcement, it takes no later state of that gossip generation, so the
     * version has to reach it first. Left at the 12 this node gossips, a DSE peer dials this node, once rolled back to
     * DSE in place, at a pre-4.0 version, which the rolled-back node then also uses for that peer: on such a connection
     * DSE cannot send the verbs only DSE knows, such as the {@code READS.MULTI_RANGE_READ} of SAI queries ("Cannot
     * write message ... to legacy node"), until the peer restarts. With the DSE version, the peer dials it at that
     * version; a restart on this software gossips 12 again, and the DSE peers negotiate down as at the first start
     * after the upgrade. A DSE node that is down meanwhile is not sent the version, and is reported with those that
     * did not confirm it: it gets the version from the other nodes only while they still hold this gossip generation,
     * not once they have seen this node's next start, and a restart leaves it no version for this node.
     * <p>
     * From then on ({@link #refusingPre40Handshakes()}) this node neither sends nor answers a pre-4.0 first message: a
     * DSE peer stores the dialect of such a handshake as this node's version, over the DSE version, and peers reconnect
     * while this node drains, also after it announced its shutdown to them. The connections already made stay up, and
     * 4.0-style handshakes are made; a message that needs a new connection to or from a DSE peer is lost, as when the
     * node stops: a DSE peer to which this node has no open connection does not get the version, and the answer of
     * one that needs a new connection back is lost, so that it is reported though it took the version.
     * <p>
     * A peer counts as having taken the version when it answers the {@code ECHO_REQ} and its {@code ACK2} was not
     * dropped (refused, expired, discarded or not serialized): such a drop comes before the {@code ECHO_REQ} queued
     * behind it is answered, and removes the {@code ACK2}'s callback at once, which is checked after the wait. A DSE
     * peer that is down is taken from the DSE peers this node knows ({@link #knownDsePeers}): after a restart of this
     * node, one down since then gossips nothing, and is known by its stored release.
     *
     * @return the version sent, the peers that took it, those that did not confirm it and those that are down; null
     * when nothing was sent: not in the DSE 6 mode, no local gossip state, or no live DSE peer (a DSE peer that is
     * down is then reported in a WARN)
     */
    @VisibleForTesting
    @Nullable
    static SentDseVersion sendDseVersionBeforeShutdown(long timeoutMillis)
    {
        if (!DseCompat.isDse6()
            || Gossiper.instance.getEndpointStateForEndpoint(FBUtilities.getBroadcastAddressAndPort()) == null)
            return null;
        Map<InetAddressAndPort, Integer> peers = liveDsePeers();
        Set<InetAddressAndPort> down = downDsePeers();
        if (peers.isEmpty())
        {
            if (!down.isEmpty())
                logger.warn("Sent no NET_VERSION before the shutdown: the DSE peers {} are down, and may dial " +
                            "this node at a pre-4.0 version if it comes back as DSE", down);
            return null;
        }
        int version = lowest(peers.values());
        refusingPre40Handshakes = true;
        VersionedValue netVersion = StorageService.instance.valueFactory.networkVersion(version);
        Gossiper.instance.addLocalApplicationState(ApplicationState.NET_VERSION, netVersion);
        Message<GossipDigestAck2> states = Gossiper.instance.ownStatesAck2(netVersion.version);
        // the ACK2's callback, which only tells whether it was dropped, must outlive the wait
        long waitNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        Message<GossipDigestAck2> ack2 = Message.out(Verb.GOSSIP_DIGEST_ACK2, states.payload,
                                                     Math.max(states.expiresAtNanos(),
                                                              approxTime.now() + 2 * waitNanos));
        Set<InetAddressAndPort> answered = ConcurrentHashMap.newKeySet();
        Set<InetAddressAndPort> ack2Kept = new TreeSet<>();
        CountDownLatch done = CountDownLatch.newCountDownLatch(peers.size());
        try
        {
            for (InetAddressAndPort peer : peers.keySet())
                sendVersionAndEcho(ack2, peer, answered, done);
            done.awaitUninterruptibly(timeoutMillis, TimeUnit.MILLISECONDS);
        }
        finally
        {
            // a drop removes the ACK2's callback at once (its onFailure would come later, on another thread); the
            // callbacks are removed in any case, as they would expire long after the drain
            for (InetAddressAndPort peer : peers.keySet())
                if (MessagingService.instance().callbacks.remove(ack2.id(), peer) != null)
                    ack2Kept.add(peer);
        }
        Set<InetAddressAndPort> took = new TreeSet<>(answered);
        took.retainAll(ack2Kept);
        SentDseVersion sent = new SentDseVersion(version, peers.keySet(), took, down);
        if (sent.unanswered.isEmpty() && sent.down.isEmpty())
            logger.info("Sent NET_VERSION {} to the live DSE peers {} before the shutdown, and each took it: " +
                        "they dial this node at DSE version {} if it comes back as DSE",
                        version, sent.answered, version);
        else
            logger.warn("Sent NET_VERSION {} to the live DSE peers {} before the shutdown, and {} did not " +
                        "confirm it: those may dial this node at a pre-4.0 version if it comes back as DSE",
                        version, peers.keySet(), sent.notConfirmed());
        return sent;
    }

    /**
     * Sends {@code ack2} to {@code peer} with a callback that only tells, by being still there, that it was not
     * dropped, then an {@code ECHO_REQ}, whose answer adds the peer to {@code answered}; {@code done} counts the
     * echoes that ended.
     */
    private static void sendVersionAndEcho(Message<GossipDigestAck2> ack2, InetAddressAndPort peer,
                                           Set<InetAddressAndPort> answered, CountDownLatch done)
    {
        // the ACK2 gets no answer
        MessagingService.instance().callbacks.addWithExpiration(msg -> {}, ack2, peer);
        // both on the urgent connection, in order: by size alone, a large ACK2 would take another one
        MessagingService.instance().send(ack2, peer, ConnectionType.URGENT_MESSAGES);
        RequestCallback<NoPayload> echo = new RequestCallback<NoPayload>()
        {
            @Override
            public void onResponse(Message<NoPayload> msg)
            {
                answered.add(peer);
                done.decrement();
            }

            @Override
            public boolean invokeOnFailure()
            {
                return true;
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailureReason failureReason)
            {
                done.decrement();
            }
        };
        MessagingService.instance().sendWithCallback(Message.out(Verb.ECHO_REQ, NoPayload.noPayload), peer, echo,
                                                     ConnectionType.URGENT_MESSAGES);
    }

    /**
     * What {@link #sendDseVersionBeforeShutdown(long)} sent, the peers that took it or not, and the DSE peers that are
     * down.
     */
    @VisibleForTesting
    static final class SentDseVersion
    {
        final int version;
        final Set<InetAddressAndPort> answered;
        final Set<InetAddressAndPort> unanswered;
        final Set<InetAddressAndPort> down;

        @VisibleForTesting
        SentDseVersion(int version, Set<InetAddressAndPort> sentTo, Set<InetAddressAndPort> answered,
                       Set<InetAddressAndPort> down)
        {
            this.version = version;
            // a copy: answers can still come in
            this.answered = new TreeSet<>(answered);
            this.unanswered = new TreeSet<>(sentTo);
            this.unanswered.removeAll(this.answered);
            this.down = new TreeSet<>(down);
        }

        /** The live peers that did not confirm the version and the DSE peers that are down. */
        Set<InetAddressAndPort> notConfirmed()
        {
            Set<InetAddressAndPort> peers = new TreeSet<>(unanswered);
            peers.addAll(down);
            return peers;
        }
    }

    /**
     * True once {@link #sendDseVersionBeforeShutdown} is about to send a DSE version: this node neither sends nor
     * answers a pre-4.0 first message.
     */
    static boolean refusingPre40Handshakes()
    {
        return refusingPre40Handshakes;
    }

    @VisibleForTesting
    static void unsafeSetRefusingPre40Handshakes(boolean refusing)
    {
        refusingPre40Handshakes = refusing;
    }

    /** The {@code NET_VERSION} a node gossips, or -1 when the state is null or has none or one that is not a number. */
    public static int gossipedNetVersion(EndpointState state)
    {
        VersionedValue netVersion = state == null ? null : state.getApplicationState(ApplicationState.NET_VERSION);
        return netVersion == null ? -1 : parseNetVersion(netVersion.value);
    }

    /**
     * True when {@code state} gossips the {@code NET_VERSION} of a DSE peer whose version may not be recorded yet: in a
     * DSE mode DSE 6's own (256 or more) from a node that does not gossip another release ({@link #gossipedDseVersion}),
     * or 10 or 11 from a node gossiping the {@code RELEASE_VERSION} of DSE 5.1, since a node at the pre-4.0 dialect
     * that is not DSE gossips 10 or 11 too, and in {@code DSE_5_1} the {@code dse_version} of DSE 5.1; without one any
     * that passes {@link #isDseVersion}.
     */
    static boolean gossipsDseVersion(EndpointState state)
    {
        int version = gossipedNetVersion(state);
        if (DseCompat.enabled())
            return gossipedDseVersion(state) >= 0
                   || ((version == MessagingService.VERSION_30 || version == MessagingService.VERSION_3014)
                       && gossipsDse51ReleaseVersion(state));
        return version >= 0 && isDseVersion(version, state);
    }

    /**
     * True for a recorded messaging version, or a gossiped {@code NET_VERSION}, of a DSE peer whose gossip state is
     * {@code state}: in a DSE mode one below 4.0 (DSE 6's own maps to the dialect); without one DSE 6's own (256 or
     * more), or 10 or 11 when {@code state} shows a DSE 5.1 release ({@link #gossipsDse51Release}), since a node of
     * this software started with {@code -Dds.current_messaging_version} at 10 or 11 gossips that value. In any mode,
     * not DSE 6's own from a node that gossips a release of 5.0 or later ({@link #gossipsRelease50OrLater}): a node
     * of this software drained in the DSE 6 mode, which keeps that state in gossip until it restarts.
     */
    public static boolean isDseVersion(int version, @Nullable EndpointState state)
    {
        if (version >= DseCompat.DSE_HANDSHAKE_MIN && gossipsRelease50OrLater(state))
            return false;
        if (DseCompat.enabled())
            return DseCompat.dialectFor(version) < MessagingService.VERSION_40;
        if (version >= DseCompat.DSE_HANDSHAKE_MIN)
            return true;
        return (version == MessagingService.VERSION_30 || version == MessagingService.VERSION_3014)
               && gossipsDse51Release(state);
    }

    /**
     * True when {@code state} gossips a {@code RELEASE_VERSION} of 5.0 or later, which no DSE release has: a node of
     * this software. False for one that does not parse, or none.
     */
    static boolean gossipsRelease50OrLater(@Nullable EndpointState state)
    {
        VersionedValue release = state == null ? null : state.getApplicationState(ApplicationState.RELEASE_VERSION);
        CassandraVersion parsed = release == null ? null : parseRelease(release.value);
        return parsed != null && parsed.major >= 5;
    }

    /**
     * True when {@code state} shows a DSE 5.1 release: a {@code RELEASE_VERSION}
     * ({@link DseCompat#isDse51ReleaseVersion}) or a {@code dse_version} ({@link DseCompat#isDse51DseVersion}) of
     * DSE 5.1; false for a null state.
     */
    static boolean gossipsDse51Release(@Nullable EndpointState state)
    {
        return state != null
               && (gossipsDse51ReleaseVersion(state) || DseCompat.isDse51DseVersion(gossipedDseRelease(state)));
    }

    /** True when {@code state} gossips a {@code RELEASE_VERSION} of DSE 5.1 ({@link DseCompat#isDse51ReleaseVersion}). */
    private static boolean gossipsDse51ReleaseVersion(@Nullable EndpointState state)
    {
        VersionedValue release = state == null ? null : state.getApplicationState(ApplicationState.RELEASE_VERSION);
        return release != null && DseCompat.isDse51ReleaseVersion(parseRelease(release.value));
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
