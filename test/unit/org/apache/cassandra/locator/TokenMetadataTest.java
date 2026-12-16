/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.locator;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.Iterators;
import com.google.common.collect.Multimap;

import org.junit.BeforeClass;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.service.StorageService;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import static org.apache.cassandra.Util.token;

public class TokenMetadataTest
{
    public final static String ONE = "1";
    public final static String SIX = "6";

    static TokenMetadata tmd;

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void before() throws Throwable
    {
        tmd = new TokenMetadata();
        tmd.updateNormalToken(token(ONE), InetAddressAndPort.getByName("127.0.0.1"));
        tmd.updateNormalToken(token(SIX), InetAddressAndPort.getByName("127.0.0.6"));
    }

    private static void testRingIterator(ArrayList<Token> ring, String start, boolean includeMin, String... expected)
    {
        ArrayList<Token> actual = new ArrayList<>();
        Iterators.addAll(actual, TokenMetadata.ringIterator(ring, token(start), includeMin));
        assertEquals(actual.toString(), expected.length, actual.size());
        for (int i = 0; i < expected.length; i++)
            assertEquals("Mismatch at index " + i + ": " + actual, token(expected[i]), actual.get(i));
    }

    /**
     * This test is very likely (but not guaranteed) to fail if ring invalidations are ever allowed to interleave.
     */
    @Test
    public void testConcurrentInvalidation() throws InterruptedException
    {
        long startVersion = tmd.getRingVersion();

        ExecutorService pool = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors() + 1);
        
        int invalidations = 2048;
        
        for (int i = 0; i < invalidations; i++)
            pool.execute(() -> tmd.invalidateCachedRings());

        pool.shutdown();
        
        assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        assertEquals(invalidations + startVersion, tmd.getRingVersion());
    }

    @Test
    public void testRingIterator()
    {
        ArrayList<Token> ring = tmd.sortedTokens();
        testRingIterator(ring, "2", false, "6", "1");
        testRingIterator(ring, "7", false, "1", "6");
        testRingIterator(ring, "0", false, "1", "6");
        testRingIterator(ring, "", false, "1", "6");
    }

    @Test
    public void testRingIteratorIncludeMin()
    {
        ArrayList<Token> ring = tmd.sortedTokens();
        testRingIterator(ring, "2", true, "6", "", "1");
        testRingIterator(ring, "7", true, "", "1", "6");
        testRingIterator(ring, "0", true, "1", "6", "");
        testRingIterator(ring, "", true, "1", "6", "");
    }

    @Test
    public void testRingIteratorEmptyRing()
    {
        testRingIterator(new ArrayList<Token>(), "2", false);
    }

    @Test
    public void testTopologyUpdate_RackConsolidation() throws UnknownHostException
    {
        final InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.1");
        final InetAddressAndPort second = InetAddressAndPort.getByName("127.0.0.6");
        final String DATA_CENTER = "datacenter1";
        final String RACK1 = "rack1";
        final String RACK2 = "rack2";

        DatabaseDescriptor.setEndpointSnitch(new AbstractEndpointSnitch()
        {
            @Override
            public String getRack(InetAddressAndPort endpoint)
            {
                return endpoint.equals(first) ? RACK1 : RACK2;
            }

            @Override
            public String getDatacenter(InetAddressAndPort endpoint)
            {
                return DATA_CENTER;
            }

            @Override
            public int compareEndpoints(InetAddressAndPort target, Replica a1, Replica a2)
            {
                return 0;
            }
        });

        tmd.updateNormalToken(token(ONE), first);
        tmd.updateNormalToken(token(SIX), second);

        TokenMetadata tokenMetadata = tmd.cloneOnlyTokenMap();
        assertNotNull(tokenMetadata);

        TokenMetadata.Topology topology = tokenMetadata.getTopology();
        assertNotNull(topology);

        Multimap<String, InetAddressAndPort> allEndpoints = topology.getDatacenterEndpoints();
        assertNotNull(allEndpoints);
        assertTrue(allEndpoints.size() == 2);
        assertTrue(allEndpoints.containsKey(DATA_CENTER));
        assertTrue(allEndpoints.get(DATA_CENTER).contains(first));
        assertTrue(allEndpoints.get(DATA_CENTER).contains(second));

        Map<String, ImmutableMultimap<String, InetAddressAndPort>> racks = topology.getDatacenterRacks();
        assertNotNull(racks);
        assertTrue(racks.size() == 1);
        assertTrue(racks.containsKey(DATA_CENTER));
        assertTrue(racks.get(DATA_CENTER).size() == 2);
        assertTrue(racks.get(DATA_CENTER).containsKey(RACK1));
        assertTrue(racks.get(DATA_CENTER).containsKey(RACK2));
        assertTrue(racks.get(DATA_CENTER).get(RACK1).contains(first));
        assertTrue(racks.get(DATA_CENTER).get(RACK2).contains(second));

        DatabaseDescriptor.setEndpointSnitch(new AbstractEndpointSnitch()
        {
            @Override
            public String getRack(InetAddressAndPort endpoint)
            {
                return RACK1;
            }

            @Override
            public String getDatacenter(InetAddressAndPort endpoint)
            {
                return DATA_CENTER;
            }

            @Override
            public int compareEndpoints(InetAddressAndPort target, Replica a1, Replica a2)
            {
                return 0;
            }
        });

        tokenMetadata.updateTopology(first);
        topology = tokenMetadata.updateTopology(second);

        allEndpoints = topology.getDatacenterEndpoints();
        assertNotNull(allEndpoints);
        assertTrue(allEndpoints.size() == 2);
        assertTrue(allEndpoints.containsKey(DATA_CENTER));
        assertTrue(allEndpoints.get(DATA_CENTER).contains(first));
        assertTrue(allEndpoints.get(DATA_CENTER).contains(second));

        racks = topology.getDatacenterRacks();
        assertNotNull(racks);
        assertTrue(racks.size() == 1);
        assertTrue(racks.containsKey(DATA_CENTER));
        assertTrue(racks.get(DATA_CENTER).size() == 2);
        assertTrue(racks.get(DATA_CENTER).containsKey(RACK1));
        assertFalse(racks.get(DATA_CENTER).containsKey(RACK2));
        assertTrue(racks.get(DATA_CENTER).get(RACK1).contains(first));
        assertTrue(racks.get(DATA_CENTER).get(RACK1).contains(second));
    }

    @Test
    public void testTopologyUpdate_RackExpansion() throws UnknownHostException
    {
        final InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.1");
        final InetAddressAndPort second = InetAddressAndPort.getByName("127.0.0.6");
        final String DATA_CENTER = "datacenter1";
        final String RACK1 = "rack1";
        final String RACK2 = "rack2";

        DatabaseDescriptor.setEndpointSnitch(new AbstractEndpointSnitch()
        {
            @Override
            public String getRack(InetAddressAndPort endpoint)
            {
                return RACK1;
            }

            @Override
            public String getDatacenter(InetAddressAndPort endpoint)
            {
                return DATA_CENTER;
            }

            @Override
            public int compareEndpoints(InetAddressAndPort target, Replica a1, Replica a2)
            {
                return 0;
            }
        });

        tmd.updateNormalToken(token(ONE), first);
        tmd.updateNormalToken(token(SIX), second);

        TokenMetadata tokenMetadata = tmd.cloneOnlyTokenMap();
        assertNotNull(tokenMetadata);

        TokenMetadata.Topology topology = tokenMetadata.getTopology();
        assertNotNull(topology);

        Multimap<String, InetAddressAndPort> allEndpoints = topology.getDatacenterEndpoints();
        assertNotNull(allEndpoints);
        assertTrue(allEndpoints.size() == 2);
        assertTrue(allEndpoints.containsKey(DATA_CENTER));
        assertTrue(allEndpoints.get(DATA_CENTER).contains(first));
        assertTrue(allEndpoints.get(DATA_CENTER).contains(second));

        Map<String, ImmutableMultimap<String, InetAddressAndPort>> racks = topology.getDatacenterRacks();
        assertNotNull(racks);
        assertTrue(racks.size() == 1);
        assertTrue(racks.containsKey(DATA_CENTER));
        assertTrue(racks.get(DATA_CENTER).size() == 2);
        assertTrue(racks.get(DATA_CENTER).containsKey(RACK1));
        assertFalse(racks.get(DATA_CENTER).containsKey(RACK2));
        assertTrue(racks.get(DATA_CENTER).get(RACK1).contains(first));
        assertTrue(racks.get(DATA_CENTER).get(RACK1).contains(second));

        DatabaseDescriptor.setEndpointSnitch(new AbstractEndpointSnitch()
        {
            @Override
            public String getRack(InetAddressAndPort endpoint)
            {
                return endpoint.equals(first) ? RACK1 : RACK2;
            }

            @Override
            public String getDatacenter(InetAddressAndPort endpoint)
            {
                return DATA_CENTER;
            }

            @Override
            public int compareEndpoints(InetAddressAndPort target, Replica a1, Replica a2)
            {
                return 0;
            }
        });

        topology = tokenMetadata.updateTopology();

        allEndpoints = topology.getDatacenterEndpoints();
        assertNotNull(allEndpoints);
        assertTrue(allEndpoints.size() == 2);
        assertTrue(allEndpoints.containsKey(DATA_CENTER));
        assertTrue(allEndpoints.get(DATA_CENTER).contains(first));
        assertTrue(allEndpoints.get(DATA_CENTER).contains(second));

        racks = topology.getDatacenterRacks();
        assertNotNull(racks);
        assertTrue(racks.size() == 1);
        assertTrue(racks.containsKey(DATA_CENTER));
        assertTrue(racks.get(DATA_CENTER).size() == 2);
        assertTrue(racks.get(DATA_CENTER).containsKey(RACK1));
        assertTrue(racks.get(DATA_CENTER).containsKey(RACK2));
        assertTrue(racks.get(DATA_CENTER).get(RACK1).contains(first));
        assertTrue(racks.get(DATA_CENTER).get(RACK2).contains(second));
    }

    @Test
    public void testEndpointSizes() throws UnknownHostException
    {
        final InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.1");
        final InetAddressAndPort second = InetAddressAndPort.getByName("127.0.0.6");

        tmd.updateNormalToken(token(ONE), first);
        tmd.updateNormalToken(token(SIX), second);

        TokenMetadata tokenMetadata = tmd.cloneOnlyTokenMap();
        assertNotNull(tokenMetadata);

        tokenMetadata.updateHostId(UUID.randomUUID(), first);
        tokenMetadata.updateHostId(UUID.randomUUID(), second);

        assertEquals(2, tokenMetadata.getSizeOfAllEndpoints());
        assertEquals(0, tokenMetadata.getSizeOfLeavingEndpoints());
        assertEquals(0, tokenMetadata.getSizeOfMovingEndpoints());

        tokenMetadata.addLeavingEndpoint(first);
        assertEquals(1, tokenMetadata.getSizeOfLeavingEndpoints());

        tokenMetadata.removeEndpoint(first);
        assertEquals(0, tokenMetadata.getSizeOfLeavingEndpoints());
        assertEquals(1, tokenMetadata.getSizeOfAllEndpoints());

        tokenMetadata.addMovingEndpoint(token(SIX), second);
        assertEquals(1, tokenMetadata.getSizeOfMovingEndpoints());

        tokenMetadata.removeFromMoving(second);
        assertEquals(0, tokenMetadata.getSizeOfMovingEndpoints());

        tokenMetadata.removeEndpoint(second);
        assertEquals(0, tokenMetadata.getSizeOfAllEndpoints());
        assertEquals(0, tokenMetadata.getSizeOfLeavingEndpoints());
        assertEquals(0, tokenMetadata.getSizeOfMovingEndpoints());
    }

    @Test
    public void testRemoveEndpointTokenChange() throws Exception
    {
        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        metadata.clearUnsafe();

        Collection<Token> tokens = new HashSet<>();
        tokens.add(DatabaseDescriptor.getPartitioner().getRandomToken());
        tokens.add(DatabaseDescriptor.getPartitioner().getRandomToken());

        InetAddressAndPort ep1 = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort ep2 = InetAddressAndPort.getByName("127.0.0.2");

        Multimap<InetAddressAndPort, Token> endpointTokens = HashMultimap.create();
        for (Token token : tokens)
            endpointTokens.put(ep1, token);

        endpointTokens.put(ep2, DatabaseDescriptor.getPartitioner().getRandomToken());

        long ver = metadata.getRingVersion();
        metadata.updateNormalTokens(endpointTokens);
        assertTrue(metadata.getRingVersion() > ver);

        // Remove a normal endpoint
        assertTrue(metadata.isMember(ep2));
        ver = metadata.getRingVersion();
        metadata.removeEndpoint(ep2);
        assertFalse(metadata.isMember(ep2));
        assertTrue(metadata.getRingVersion() > ver);

        // Remove a non-exist endpoint (e.g. proxy node is not part of token metadata)
        InetAddressAndPort ep3 = InetAddressAndPort.getByName("127.0.0.3");
        assertFalse(metadata.isMember(ep3));
        ver = metadata.getRingVersion();
        metadata.removeEndpoint(ep3);
        assertEquals(ver, metadata.getRingVersion());
    }

    @Test
    public void testUpdateAddressForNormalTokens() throws UnknownHostException
    {
        final InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.1");
        final InetAddressAndPort second = InetAddressAndPort.getByName("127.0.0.6");

        tmd.updateNormalToken(token(ONE), first);
        tmd.updateNormalToken(token(SIX), second);

        assertEquals(tmd.getTokens(first).size(), 1);
        assertEquals(tmd.getTokens(first).iterator().next(), token(ONE));

        assertEquals(tmd.getTokens(second).size(), 1);
        assertEquals(tmd.getTokens(second).iterator().next(), token(SIX));

        InetAddressAndPort updatedNode = InetAddressAndPort.getByName("127.0.0.10");
        assertThatThrownBy(() -> tmd.updateAddressForNormalTokens(Collections.singleton(token(SIX)), first, updatedNode))
                          .hasMessageContaining("different set of tokens");
        tmd.updateAddressForNormalTokens(Collections.singleton(token(ONE)), first, updatedNode);

        assertEquals(tmd.getTokens(updatedNode).size(), 1);
        assertEquals(tmd.getTokens(updatedNode).iterator().next(), token(ONE));

        assertEquals(tmd.getTokens(second).size(), 1);
        assertEquals(tmd.getTokens(second).iterator().next(), token(SIX));
    }

    @Test
    public void testUpdateAddressForHostId() throws UnknownHostException
    {
        final InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.1");
        UUID firstId = UUID.randomUUID();

        final InetAddressAndPort second = InetAddressAndPort.getByName("127.0.0.6");
        UUID secondId = UUID.randomUUID();

        tmd.updateHostId(firstId, first);
        tmd.updateHostId(secondId, second);

        assertEquals(tmd.getHostId(first), firstId);
        assertEquals(tmd.getHostId(second), secondId);

        InetAddressAndPort updatedNode = InetAddressAndPort.getByName("127.0.0.10");
        tmd.updateAddressForHostId(secondId, second, updatedNode);

        assertEquals(tmd.getHostId(first), firstId);
        assertEquals(tmd.getHostId(updatedNode), secondId);
    }

    /**
     * A node restarting has its tokens, location and host id applied again, unchanged.
     */
    @Test
    public void testPlacementUnchangedBySameStateAppliedAgain() throws UnknownHostException
    {
        LocationSnitch snitch = new LocationSnitch();
        TokenMetadata metadata = new TokenMetadata(snitch);
        InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort second = InetAddressAndPort.getByName("127.0.0.6");
        UUID firstId = UUID.randomUUID();
        UUID secondId = UUID.randomUUID();
        metadata.updateHostId(firstId, first);
        metadata.updateNormalTokens(Arrays.asList(token(ONE), token("3")), first);
        metadata.updateHostId(secondId, second);
        metadata.updateNormalToken(token(SIX), second);
        long changes = metadata.getPlacementChanges();

        metadata.updateHostId(firstId, first);
        metadata.updateHostIds(Collections.singletonMap(secondId, second));
        metadata.updateNormalTokens(Arrays.asList(token("3"), token(ONE)), first);
        Multimap<InetAddressAndPort, Token> endpointTokens = HashMultimap.create();
        endpointTokens.putAll(first, Arrays.asList(token(ONE), token("3")));
        endpointTokens.put(second, token(SIX));
        metadata.updateNormalTokens(endpointTokens);
        metadata.updateTopology(first);
        metadata.updateTopology();

        assertEquals(changes, metadata.getPlacementChanges());
    }

    /**
     * Bootstrap tokens, leaving and moving endpoints and pending ranges are not where data is placed, nor is the host id
     * a node announces before it joins.
     */
    @Test
    public void testPlacementUnchangedByPendingChanges() throws UnknownHostException
    {
        InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort second = InetAddressAndPort.getByName("127.0.0.6");
        InetAddressAndPort joining = InetAddressAndPort.getByName("127.0.0.3");
        long changes = tmd.getPlacementChanges();

        tmd.updateHostId(UUID.randomUUID(), joining);
        tmd.addBootstrapTokens(Collections.singleton(token("3")), joining);
        tmd.addLeavingEndpoint(first);
        tmd.addMovingEndpoint(token("5"), second);
        tmd.removeFromMoving(second);
        tmd.removeBootstrapTokens(Collections.singleton(token("3")));
        // as a node that failed to bootstrap is removed
        tmd.removeEndpoint(joining);

        assertEquals(changes, tmd.getPlacementChanges());
    }

    @Test
    public void testPlacementChangedByJoinMoveAndLeave() throws UnknownHostException
    {
        InetAddressAndPort third = InetAddressAndPort.getByName("127.0.0.3");
        long changes = tmd.getPlacementChanges();

        tmd.updateNormalToken(token("3"), third);
        assertEquals("join", ++changes, tmd.getPlacementChanges());
        // without having been a moving endpoint
        tmd.updateNormalToken(token("4"), third);
        assertEquals("move", ++changes, tmd.getPlacementChanges());
        tmd.updateNormalTokens(Arrays.asList(token("4"), token(SIX)), third);
        assertEquals("token of another member taken over", ++changes, tmd.getPlacementChanges());
        tmd.removeEndpoint(third);
        assertEquals("leave", ++changes, tmd.getPlacementChanges());
    }

    @Test
    public void testPlacementChangedByLocation() throws UnknownHostException
    {
        LocationSnitch snitch = new LocationSnitch();
        TokenMetadata metadata = new TokenMetadata(snitch);
        InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort second = InetAddressAndPort.getByName("127.0.0.6");
        metadata.updateNormalToken(token(ONE), first);
        metadata.updateNormalToken(token(SIX), second);
        long changes = metadata.getPlacementChanges();

        snitch.racks.put(first, "rack2");
        metadata.updateTopology(first);
        assertEquals("rack of one", ++changes, metadata.getPlacementChanges());
        metadata.updateTopology(first);
        assertEquals(changes, metadata.getPlacementChanges());

        snitch.datacenters.put(second, "datacenter2");
        metadata.updateTopology();
        assertEquals("datacenter of all", ++changes, metadata.getPlacementChanges());
        metadata.updateTopology();
        assertEquals(changes, metadata.getPlacementChanges());

        // a node restarting in another rack, with its tokens unchanged
        snitch.racks.put(first, "rack3");
        metadata.updateNormalToken(token(ONE), first);
        assertEquals("rack with the tokens applied again", ++changes, metadata.getPlacementChanges());
    }

    @Test
    public void testPlacementChangedByHostId() throws UnknownHostException
    {
        InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort second = InetAddressAndPort.getByName("127.0.0.6");
        tmd.updateHostId(UUID.randomUUID(), first);
        tmd.updateHostId(UUID.randomUUID(), second);
        long changes = tmd.getPlacementChanges();

        tmd.updateHostId(UUID.randomUUID(), first);
        assertEquals(++changes, tmd.getPlacementChanges());
        tmd.updateHostIds(Collections.singletonMap(UUID.randomUUID(), second));
        assertEquals(++changes, tmd.getPlacementChanges());
        tmd.updateAddressForHostId(tmd.getHostId(second), second, InetAddressAndPort.getByName("127.0.0.10"));
        assertEquals(++changes, tmd.getPlacementChanges());
    }

    @Test
    public void testPlacementChangedByUpdateAddressForNormalTokens() throws UnknownHostException
    {
        long changes = tmd.getPlacementChanges();
        tmd.updateAddressForNormalTokens(Collections.singleton(token(ONE)), InetAddressAndPort.getByName("127.0.0.1"),
                                         InetAddressAndPort.getByName("127.0.0.10"));
        assertEquals(++changes, tmd.getPlacementChanges());
    }

    /**
     * Places every endpoint in datacenter1 and rack1, unless told otherwise.
     */
    private static final class LocationSnitch extends AbstractEndpointSnitch
    {
        final Map<InetAddressAndPort, String> datacenters = new HashMap<>();
        final Map<InetAddressAndPort, String> racks = new HashMap<>();

        @Override
        public String getRack(InetAddressAndPort endpoint)
        {
            return racks.getOrDefault(endpoint, "rack1");
        }

        @Override
        public String getDatacenter(InetAddressAndPort endpoint)
        {
            return datacenters.getOrDefault(endpoint, "datacenter1");
        }

        @Override
        public int compareEndpoints(InetAddressAndPort target, Replica a1, Replica a2)
        {
            return 0;
        }
    }
}
