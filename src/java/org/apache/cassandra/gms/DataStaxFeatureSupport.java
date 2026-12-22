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
package org.apache.cassandra.gms;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.IPeerInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Tells whether the nodes a request can contact support a DataStax-only feature of it, such as a query option that
 * older nodes can't read, by the messaging versions they announced and those of our connections to them.
 */
public final class DataStaxFeatureSupport
{
    /** The results of {@link #checkRead50} per keyspace and scope. */
    private static final PeerCheckCache<Set<InetAddressAndPort>> read50Checks = new PeerCheckCache<>(DataStaxFeatureSupport::checkRead50);

    private DataStaxFeatureSupport()
    {
    }

    /**
     * Returns the nodes that a read of the given keyspace at the given consistency level can contact, plus this node,
     * that aren't on a 5.0 messaging version (see {@link MessagingService#isVersion50OrLater}): only this node at
     * NODE_LOCAL, the nodes of this node's datacenter at LOCAL_ONE, LOCAL_QUORUM and LOCAL_SERIAL, every node in the
     * ring otherwise. A node counts as in {@link #supports}, a live node whose version isn't known yet among them. The
     * result is reused until the nodes change (see {@link PeerCheckCache}).
     */
    public static Set<InetAddressAndPort> nodesBefore50ForRead(String keyspace, ConsistencyLevel consistency)
    {
        if (consistency == ConsistencyLevel.NODE_LOCAL)
            return nodesNotSupporting(Collections.emptySet(), MessagingService::isVersion50OrLater);
        return read50Checks.get(keyspace, consistency);
    }

    private static Set<InetAddressAndPort> checkRead50(String keyspace, @Nullable String datacenter)
    {
        return nodesNotSupporting(readEndpoints(keyspace, datacenter), MessagingService::isVersion50OrLater);
    }

    /**
     * Returns the nodes among the given endpoints, plus this node, that don't support what the given messaging versions
     * support (see {@link #supports}), a live node whose version isn't known among them.
     */
    private static Set<InetAddressAndPort> nodesNotSupporting(Iterable<InetAddressAndPort> endpoints, IntPredicate supportedVersion)
    {
        Set<InetAddressAndPort> nodes = new HashSet<>();

        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        if (!supportedVersion.test(MessagingService.current_version))
            nodes.add(local);

        for (InetAddressAndPort node : endpoints)
        {
            if (!node.equals(local) && !supports(node, supportedVersion, false))
                nodes.add(node);
        }
        return nodes;
    }

    /**
     * Returns the nodes in the ring of the given keyspace, replicas or not, that a read can contact: those of the given
     * datacenter, or every node if it's {@code null}.
     */
    public static Set<InetAddressAndPort> readEndpoints(String keyspace, @Nullable String datacenter)
    {
        // the endpoints with a host ID include the ring members, whose host ID is set before their tokens
        TokenMetadata tokenMetadata = StorageService.instance.getTokenMetadataForKeyspace(keyspace);
        Set<InetAddressAndPort> scoped = new HashSet<>();
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        for (InetAddressAndPort endpoint : tokenMetadata.getAllEndpoints())
        {
            if (datacenter == null || datacenter.equals(snitch.getDatacenter(endpoint)))
                scoped.add(endpoint);
        }
        return scoped;
    }

    /**
     * Refuses a query option that needs this node and the nodes that a read of the given keyspace at the given
     * consistency level can contact on the given messaging version or later: only this node at NODE_LOCAL, the nodes
     * of this node's datacenter at LOCAL_ONE, LOCAL_QUORUM and LOCAL_SERIAL, every node in the ring otherwise. A node
     * counts by our messaging connections to it (see {@link MessagingService#hasConnectionWithVersionNotMatching}): a
     * node without a connection isn't refused. Nothing is checked with {@code new_feature_peer_version_check: none}.
     *
     * @throws InvalidRequestException with the given message if a node is on an earlier version
     */
    public static void checkConnectionsSupport(String keyspace, ConsistencyLevel consistency, int version, String message)
    {
        if (DatabaseDescriptor.getNewFeaturePeerVersionCheck() == Config.NewFeaturePeerVersionCheck.none)
            return;

        if (MessagingService.current_version < version)
            throw new InvalidRequestException(message);

        if (consistency == ConsistencyLevel.NODE_LOCAL)
            return;

        MessagingService messaging = MessagingService.instance();
        String datacenter = consistency.isDatacenterLocal() ? DatabaseDescriptor.getLocalDataCenter() : null;
        for (InetAddressAndPort node : readEndpoints(keyspace, datacenter))
        {
            if (messaging.hasConnectionWithVersionNotMatching(node, v -> v >= version))
                throw new InvalidRequestException(message);
        }
    }

    /**
     * Whether the given peer supports what the given messaging versions support: the version it announced and every
     * connection to it are supported. A peer whose version isn't known doesn't while it's alive, or always if
     * {@code unknownIsUnsupported}; a peer that {@link Nodes} doesn't know can't be alive in gossip.
     */
    public static boolean supports(InetAddressAndPort node, IntPredicate supportedVersion, boolean unknownIsUnsupported)
    {
        MessagingService messaging = MessagingService.instance();
        Integer messagingVersion = messaging.versions.getRawIfKnown(node);
        if (messagingVersion != null && !supportedVersion.test(messagingVersion))
            return false;

        if (messaging.hasConnectionWithVersionNotMatching(node, supportedVersion))
            return false;

        if (messagingVersion != null)
            return true;

        // A node whose version isn't known counts only while it's alive, as it's about to announce it, unless the
        // caller asks for every node. Versions are only kept in memory: after a restart of this node, a node that is
        // still down is unknown until it's back.
        if (unknownIsUnsupported)
            return false;

        // A ring member that Nodes doesn't know (such as a peer of a custom token metadata provider) has never had its
        // gossip state installed here: gossip records a node in Nodes when it installs its state
        // (Gossiper#putEndpointState), before the node can be marked alive. So the failure detector shouldn't be asked
        // about it (it would log an "Unknown endpoint" error).
        IPeerInfo peer = Nodes.peers().get(node);
        if (peer == null || peer.isRemoved())
            return true;

        return !IFailureDetector.instance.isAlive(node);
    }
}
