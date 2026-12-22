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

package org.apache.cassandra.cql3.validation.operations;

import java.util.Collections;
import java.util.UUID;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.SimpleSnitch;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link SelectStatement} refuses a GROUP BY function while the query can reach a node on a DataStax 4.0 messaging
 * version, see {@link SelectStatement#GROUP_BY_FUNCTION_PEER_VERSION_ERROR}. The peers are fake: they only exist in the
 * token metadata, the snitch and the messaging versions, so the checks call {@link SelectStatement#getQuery} directly.
 */
public class SelectGroupByPeerVersionTest extends CQLTester
{
    private static final String REMOTE_DC = "datacenter2";
    private static final String GROUP_BY_FUNCTION = "SELECT pk, floor(time, 5m), count(v) FROM %s WHERE pk = 1 " +
                                                    "GROUP BY pk, floor(time, 5m)";
    private static final String GROUP_BY_COLUMNS = "SELECT pk, time, count(v) FROM %s WHERE pk = 1 GROUP BY pk, time";
    private static final String REFUSAL = "GROUP BY functions aren't supported";

    private InetAddressAndPort localPeer;
    private InetAddressAndPort remotePeer;
    private IEndpointSnitch previousSnitch;

    // before any fake peer is in the ring, so that gossip doesn't learn of them and connect to them
    @BeforeClass
    public static void startNetwork()
    {
        requireNetwork();
    }

    @Before
    public void addPeers() throws Exception
    {
        localPeer = InetAddressAndPort.getByName("127.0.0.2");
        remotePeer = InetAddressAndPort.getByName("127.0.0.3");

        previousSnitch = DatabaseDescriptor.getEndpointSnitch();
        InetAddressAndPort remote = remotePeer;
        DatabaseDescriptor.setEndpointSnitch(new SimpleSnitch()
        {
            @Override
            public String getDatacenter(InetAddressAndPort endpoint)
            {
                return remote.equals(endpoint) ? REMOTE_DC : super.getDatacenter(endpoint);
            }
        });

        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        for (InetAddressAndPort peer : new InetAddressAndPort[]{ localPeer, remotePeer })
        {
            metadata.updateHostId(UUID.randomUUID(), peer);
            metadata.updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), peer);
        }

        createTable("CREATE TABLE %s (pk int, time timestamp, v int, PRIMARY KEY (pk, time))");
    }

    @After
    public void removePeers()
    {
        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        for (InetAddressAndPort peer : new InetAddressAndPort[]{ localPeer, remotePeer })
        {
            MessagingService.instance().versions.reset(peer);
            metadata.removeEndpoint(peer);
        }
        DatabaseDescriptor.setEndpointSnitch(previousSnitch);
    }

    @Test
    public void testOldPeerInLocalDatacenter()
    {
        MessagingService.instance().versions.set(localPeer, MessagingService.VERSION_DS_12);

        assertRefused(GROUP_BY_FUNCTION, ConsistencyLevel.QUORUM, localPeer);
        assertRefused(GROUP_BY_FUNCTION, ConsistencyLevel.ONE, localPeer);
        assertRefused(GROUP_BY_FUNCTION, ConsistencyLevel.LOCAL_ONE, localPeer);
        assertRefused(GROUP_BY_FUNCTION, ConsistencyLevel.LOCAL_QUORUM, localPeer);
        assertAccepted(GROUP_BY_FUNCTION, ConsistencyLevel.NODE_LOCAL);
        assertAccepted(GROUP_BY_COLUMNS, ConsistencyLevel.QUORUM);
        assertAccepted(GROUP_BY_COLUMNS, ConsistencyLevel.LOCAL_ONE);
    }

    @Test
    public void testOldPeerInRemoteDatacenter()
    {
        MessagingService.instance().versions.set(remotePeer, MessagingService.VERSION_DS_10);

        assertRefused(GROUP_BY_FUNCTION, ConsistencyLevel.QUORUM, remotePeer);
        assertRefused(GROUP_BY_FUNCTION, ConsistencyLevel.ONE, remotePeer);
        assertAccepted(GROUP_BY_FUNCTION, ConsistencyLevel.LOCAL_ONE);
        assertAccepted(GROUP_BY_FUNCTION, ConsistencyLevel.LOCAL_QUORUM);
        assertAccepted(GROUP_BY_COLUMNS, ConsistencyLevel.QUORUM);
    }

    @Test
    public void testPeerVersionUnknownOrUpgraded()
    {
        // No version known yet for either peer, and neither is alive
        assertAccepted(GROUP_BY_FUNCTION, ConsistencyLevel.QUORUM);

        MessagingService.instance().versions.set(localPeer, MessagingService.VERSION_DS_11);
        MessagingService.instance().versions.set(remotePeer, MessagingService.VERSION_DS_11);
        assertRefused(GROUP_BY_FUNCTION, ConsistencyLevel.QUORUM, localPeer);

        MessagingService.instance().versions.set(localPeer, MessagingService.VERSION_DS_20);
        assertAccepted(GROUP_BY_FUNCTION, ConsistencyLevel.LOCAL_ONE);
        assertRefused(GROUP_BY_FUNCTION, ConsistencyLevel.QUORUM, remotePeer);

        MessagingService.instance().versions.set(remotePeer, MessagingService.VERSION_50);
        assertAccepted(GROUP_BY_FUNCTION, ConsistencyLevel.QUORUM);
    }

    @Test
    public void testRefusalReachesTheClient()
    {
        MessagingService.instance().versions.set(localPeer, MessagingService.VERSION_DS_12);

        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.LOCAL_ONE })
            assertThatThrownBy(() -> executeNet(ProtocolVersion.CURRENT, cl, GROUP_BY_FUNCTION))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining(REFUSAL)
            .hasMessageContaining(localPeer.toString());
    }

    private void assertRefused(String query, ConsistencyLevel cl, InetAddressAndPort oldPeer)
    {
        assertThatThrownBy(() -> getQuery(query, cl))
        .as("%s at %s", query, cl)
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining(REFUSAL)
        .hasMessageContaining(oldPeer.toString());
    }

    private void assertAccepted(String query, ConsistencyLevel cl)
    {
        assertThatCode(() -> getQuery(query, cl)).as("%s at %s", query, cl).doesNotThrowAnyException();
    }

    private void getQuery(String query, ConsistencyLevel cl)
    {
        SelectStatement select = (SelectStatement) parseStatement(query);
        select.getQuery(QueryOptions.forInternalCalls(cl, Collections.emptyList()), FBUtilities.nowInSeconds());
    }
}
