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

package org.apache.cassandra.repair.purge;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import com.google.common.collect.ImmutableSet;
import org.junit.rules.ExternalResource;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.service.PendingRangeCalculatorService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.t;

/**
 * A ring of peers that exist only in this node's token metadata, or also in its gossip state if announced, cleared
 * before each test and put back as it was after it.
 */
final class FakeRing extends ExternalResource
{
    final TokenMetadata tokenMetadata = StorageService.instance.getTokenMetadata();
    private final boolean withPartner;
    private final Set<InetAddressAndPort> announced = new HashSet<>();
    private TokenMetadata ringBefore;

    InetAddressAndPort partnerAddress;
    UUID partner;
    // this node and the partner
    Set<UUID> replicas;

    private FakeRing(boolean withPartner)
    {
        this.withPartner = withPartner;
    }

    static FakeRing empty()
    {
        return new FakeRing(false);
    }

    /**
     * This node with tokens 0 and 1000 and its partner with tokens 1 and 999, so that at replication factor 2 the two
     * are the replicas of every token, and a repair of the two covers it. At replication factor 1 a table with the
     * option would be unrestricted.
     */
    static FakeRing withPartner()
    {
        return new FakeRing(true);
    }

    @Override
    protected void before()
    {
        ringBefore = tokenMetadata.cloneOnlyTokenMap();
        tokenMetadata.clearUnsafe();
        if (!withPartner)
            return;

        UUID localHostId = SystemKeyspace.getLocalHostId();
        join(FBUtilities.getBroadcastAddressAndPort(), localHostId, 0, 1000);
        partnerAddress = address("127.0.0.4");
        partner = UUID.randomUUID();
        join(partnerAddress, partner, 1, 999);
        replicas = ImmutableSet.of(localHostId, partner);
    }

    @Override
    protected void after()
    {
        for (InetAddressAndPort endpoint : announced)
        {
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(endpoint));
            Nodes.peers().remove(endpoint, true, true);
        }
        tokenMetadata.clearUnsafe();
        ringBefore.getEndpointToHostIdMapForReading().forEach((endpoint, hostId) -> tokenMetadata.updateHostId(hostId, endpoint));
        tokenMetadata.updateNormalTokens(ringBefore.getEndpointToTokenMapForReading());
    }

    static InetAddressAndPort address(String address)
    {
        try
        {
            return InetAddressAndPort.getByName(address);
        }
        catch (UnknownHostException e)
        {
            throw new AssertionError(e);
        }
    }

    void join(InetAddressAndPort endpoint, UUID hostId, long... tokens)
    {
        List<Token> normalTokens = new ArrayList<>();
        for (long token : tokens)
            normalTokens.add(t(token));
        tokenMetadata.updateHostId(hostId, endpoint);
        tokenMetadata.updateNormalTokens(normalTokens, endpoint);
    }

    void join(String address, UUID hostId, long token)
    {
        join(address(address), hostId, token);
    }

    /**
     * @return the host id of the node, which joins with the token
     */
    UUID join(String address, long token)
    {
        UUID hostId = UUID.randomUUID();
        join(address, hostId, token);
        return hostId;
    }

    /**
     * Has StorageService apply the node's normal state with the tokens, as gossip does when the node joins the ring, or
     * restarts: unlike {@link #join}, a node that was not in the ring is announced as joining it. Returns once the
     * pending ranges have been calculated again.
     */
    void announceNormal(InetAddressAndPort endpoint, UUID hostId, long... tokens)
    {
        announce(endpoint, hostId, tokens, StorageService.instance.valueFactory.normal(tokens(tokens)));
    }

    /**
     * Has StorageService apply the node's left state with the tokens, as gossip does once the node has been
     * decommissioned: it leaves the ring, and is announced as leaving it. Returns once the pending ranges have been
     * calculated again.
     */
    void announceLeft(InetAddressAndPort endpoint, UUID hostId, long... tokens)
    {
        announce(endpoint, hostId, tokens, StorageService.instance.valueFactory.left(tokens(tokens), Gossiper.computeExpireTime()));
    }

    private void announce(InetAddressAndPort endpoint, UUID hostId, long[] tokens, VersionedValue status)
    {
        announced.add(endpoint);
        Gossiper.instance.initializeNodeUnsafe(endpoint, hostId, 1);
        Gossiper.instance.injectApplicationState(endpoint, ApplicationState.TOKENS, StorageService.instance.valueFactory.tokens(tokens(tokens)));
        // StorageService announces a join only for a node whose gossip state is normal
        Gossiper.instance.injectApplicationState(endpoint, ApplicationState.STATUS_WITH_PORT, status);
        StorageService.instance.onChange(endpoint, ApplicationState.STATUS_WITH_PORT, status);
        PendingRangeCalculatorService.instance.blockUntilFinished();
    }

    private static List<Token> tokens(long... tokens)
    {
        List<Token> list = new ArrayList<>();
        for (long token : tokens)
            list.add(t(token));
        return list;
    }

    /**
     * Starts the bootstrap of a node with the token, without changing the normal tokens.
     */
    void startBootstrap(String address, UUID hostId, long token, Keyspace keyspace)
    {
        tokenMetadata.updateHostId(hostId, address(address));
        tokenMetadata.addBootstrapTokens(Collections.singleton(t(token)), address(address));
        calculatePendingRanges(keyspace);
    }

    void calculatePendingRanges(Keyspace keyspace)
    {
        tokenMetadata.calculatePendingRanges(keyspace.getReplicationStrategy(), keyspace.getName());
    }
}
