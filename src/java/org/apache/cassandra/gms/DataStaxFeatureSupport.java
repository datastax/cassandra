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

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Tells whether the nodes a read can contact support a DataStax-only feature of it, such as a query option that older
 * nodes can't read, by the messaging versions they announced and those of our connections to them.
 */
public final class DataStaxFeatureSupport
{
    private DataStaxFeatureSupport()
    {
    }

    /**
     * Refuses a query option that needs the nodes the read can contact on the given messaging version or later (see
     * {@link #nodesNotSupporting}).
     *
     * @throws InvalidRequestException with the given message if a node doesn't support the option
     */
    public static void checkReadSupport(String keyspace, ConsistencyLevel consistency, int version, String message)
    {
        if (!nodesNotSupporting(keyspace, consistency, v -> v >= version).isEmpty())
            throw new InvalidRequestException(message);
    }

    /**
     * Returns the nodes that a read of the given keyspace at the given consistency level can contact, plus this node,
     * that don't support what the given messaging versions support: only this node at NODE_LOCAL, the nodes of this
     * node's datacenter at LOCAL_ONE, LOCAL_QUORUM and LOCAL_SERIAL, every node in the ring otherwise, replica or not.
     * No node is returned for a local or virtual keyspace, with {@code new_feature_peer_version_check: none}, nor in the
     * DSE modes, where {@link org.apache.cassandra.service.DseReadGuard} refuses a read of the replicas that carries
     * the feature.
     */
    public static Set<InetAddressAndPort> nodesNotSupporting(String keyspace, ConsistencyLevel consistency, IntPredicate supportedVersion)
    {
        if (DatabaseDescriptor.getNewFeaturePeerVersionCheck() == Config.NewFeaturePeerVersionCheck.none
            || DseCompat.enabled()
            || Schema.isKeyspaceWithLocalStrategy(keyspace))
            return Collections.emptySet();

        Set<InetAddressAndPort> nodes = new HashSet<>();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        if (!supportedVersion.test(MessagingService.current_version))
            nodes.add(local);

        if (consistency == ConsistencyLevel.NODE_LOCAL)
            return nodes;

        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        String datacenter = consistency.isDatacenterLocal() ? DatabaseDescriptor.getLocalDataCenter() : null;
        for (InetAddressAndPort node : StorageService.instance.getTokenMetadataForKeyspace(keyspace).getAllEndpoints())
        {
            if (!node.equals(local)
                && (datacenter == null || datacenter.equals(snitch.getDatacenter(node)))
                && !supports(node, supportedVersion))
                nodes.add(node);
        }
        return nodes;
    }

    /**
     * Whether the given peer supports what the given messaging versions support. The version it announced and every
     * connection to it must be supported. A peer whose version isn't known doesn't while it's alive, as it's about to
     * announce it.
     */
    private static boolean supports(InetAddressAndPort node, IntPredicate supportedVersion)
    {
        MessagingService messaging = MessagingService.instance();
        Integer messagingVersion = messaging.versions.getRawIfKnown(node);
        if (messagingVersion != null && !supportedVersion.test(messagingVersion))
            return false;

        if (messaging.hasConnectionWithVersionNotMatching(node, supportedVersion))
            return false;

        if (messagingVersion != null)
            return true;

        // the failure detector logs an error for a node without a gossip state, such as one of a custom token metadata provider
        return Gossiper.instance.getEndpointStateForEndpoint(node) == null || !IFailureDetector.instance.isAlive(node);
    }
}
