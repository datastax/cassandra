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

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.FakePeer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The refusal of a GROUP BY function follows the changes of the peers after a read checked them: their messaging
 * version, liveness and membership of the ring.
 */
public class SelectGroupByPeerChangeTest extends CQLTester
{
    private static final String GROUP_BY_FUNCTION = "SELECT pk, floor(time, 5m), count(v) FROM %s WHERE pk = 1 " +
                                                    "GROUP BY pk, floor(time, 5m)";

    @Before
    public void setUpTable()
    {
        createTable("CREATE TABLE %s (pk int, time timestamp, v int, PRIMARY KEY (pk, time))");
    }

    @Test
    public void testPeerVersionChanges() throws Throwable
    {
        try (FakePeer peer = new FakePeer("127.0.0.21").messagingVersion(MessagingService.VERSION_DS_12))
        {
            assertRefused(peer);
            peer.messagingVersion(MessagingService.VERSION_DS_20);
            assertAccepted();
            peer.messagingVersion(MessagingService.VERSION_DS_11);
            assertRefused(peer);
        }
    }

    @Test
    public void testPeerOfUnknownVersionComesUpAndGoesDown() throws Throwable
    {
        try (FakePeer peer = new FakePeer("127.0.0.22"))
        {
            assertAccepted();
            peer.alive(true);
            assertRefused(peer);
            peer.alive(false);
            assertAccepted();
        }
    }

    @Test
    public void testPeerLeavesTheRing() throws Throwable
    {
        try (FakePeer peer = new FakePeer("127.0.0.23").messagingVersion(MessagingService.VERSION_DS_12))
        {
            assertRefused(peer);
            StorageService.instance.getTokenMetadata().removeEndpoint(peer.address);
            assertAccepted();
        }
    }

    private void assertRefused(FakePeer peer)
    {
        assertThatThrownBy(this::getQuery).isInstanceOf(InvalidRequestException.class)
                                          .hasMessageContaining("GROUP BY functions aren't supported")
                                          .hasMessageContaining(peer.toString());
    }

    private void assertAccepted()
    {
        assertThatCode(this::getQuery).doesNotThrowAnyException();
    }

    private void getQuery()
    {
        SelectStatement select = (SelectStatement) parseStatement(GROUP_BY_FUNCTION);
        select.getQuery(QueryOptions.forInternalCalls(ConsistencyLevel.QUORUM, Collections.emptyList()), FBUtilities.nowInSeconds());
    }
}
