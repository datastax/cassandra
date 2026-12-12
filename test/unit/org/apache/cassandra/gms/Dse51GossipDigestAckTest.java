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

import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code GOSSIP_DIGEST_ACK} at version 11 in the DSE 5.1 compatibility mode. The one a DSE 5.1.51 node sent
 * ({@link Dse51Fixtures#messages}) decodes with this software's ordinals, as DSE 5.1 has Apache Cassandra 3.11's: the
 * states of the three nodes each have the release {@code 3.11.3.5151}, the {@code NET_VERSION} 11 and DSE's state, at
 * the ordinal of {@code X_11_PADDING}, naming {@code dse_version} 5.1.51. The states this node sends are in the form
 * DSE 5.1 reads.
 */
public class Dse51GossipDigestAckTest
{
    private static final Dse51Fixtures DSE51 = DseFixtures.dse51();
    /** The last ordinal DSE 5.1 knows. */
    private static final int DSE51_MAX_ORDINAL = 24;

    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void dse51Mode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void theCapturedAckIsDecodedWithThisSoftwaresOrdinals() throws Exception
    {
        Dse51Fixtures.Message captured = DSE51.messages("gossip-digest-ack").get(0);
        InetAddressAndPort sender = InetAddressAndPort.getByName(captured.from);
        Message<GossipDigestAck> message;
        try (DataInputBuffer in = new DataInputBuffer(captured.bytes))
        {
            message = Message.serializer.deserialize(in, sender, MessagingService.VERSION_3014);
            assertThat(in.available()).isZero();
        }
        assertThat(message.verb()).isEqualTo(Verb.GOSSIP_DIGEST_ACK);

        Map<InetAddressAndPort, EndpointState> states = message.payload.getEndpointStateMap();
        assertThat(states.keySet().stream().map(a -> a.getHostAddress(false)).collect(Collectors.toSet()))
        .containsExactlyInAnyOrder("127.0.51.11", "127.0.51.12", "127.0.51.13");
        for (Map.Entry<InetAddressAndPort, EndpointState> e : states.entrySet())
        {
            EndpointState state = e.getValue();
            String node = e.getKey().toString();
            assertThat(value(state, ApplicationState.RELEASE_VERSION)).as(node)
                                                                      .isEqualTo(Dse51Fixtures.RELEASE_VERSION);
            assertThat(value(state, ApplicationState.NET_VERSION)).as(node).isEqualTo("11");
            assertThat(DsePeers.gossipedNetVersion(state)).as(node).isEqualTo(MessagingService.VERSION_3014);
            assertThat(DsePeers.gossipedDseVersion(state)).as(node).isEqualTo(-1);
            assertThat(value(state, ApplicationState.X_11_PADDING)).as(node).contains(Dse51Fixtures.DSE_VERSION);
            // the capture: DSE 5.1's highest ordinal
            assertThat(state.states()).as(node).allMatch(s -> s.getKey().ordinal() <= DSE51_MAX_ORDINAL);
        }
    }

    /** The DSE state this node gossips in the mode has the entries of the captured ones but server id and health. */
    @Test
    public void thisNodeGossipsTheDseStateInDse51Form() throws Exception
    {
        Dse51Fixtures.Message captured = DSE51.messages("gossip-digest-ack").get(0);
        InetAddressAndPort sender = InetAddressAndPort.getByName(captured.from);
        Message<GossipDigestAck> message;
        try (DataInputBuffer in = new DataInputBuffer(captured.bytes))
        {
            message = Message.serializer.deserialize(in, sender, MessagingService.VERSION_3014);
        }
        VersionedValue.VersionedValueFactory factory =
            new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());
        Map<String, Object> published = JsonUtils.fromJsonMap(factory.dseState(Dse51Fixtures.DSE_VERSION).value);
        for (EndpointState state : message.payload.getEndpointStateMap().values())
        {
            Map<String, Object> dseState = JsonUtils.fromJsonMap(value(state, ApplicationState.X_11_PADDING));
            dseState.remove("server_id");
            dseState.remove("health");
            dseState.put("active", "true"); // "false" for the node that had just restarted
            assertThat(published).isEqualTo(dseState);
        }
    }

    /** Every release version this node sends to DSE 5.1 parses as on pre-4.0 nodes, which only strip -SNAPSHOT. */
    @Test
    public void releaseVersionsSentAtVersion11ParseOnPre40Nodes() throws Exception
    {
        // the pattern of CassandraVersion in Apache Cassandra 3.x
        Pattern pre40 = Pattern.compile("(\\d+)\\.(\\d+)(?:\\.(\\w+))?(\\-[.\\w]+)?([.+][.\\w]+)?");
        Map<InetAddressAndPort, EndpointState> sent = new HashMap<>();
        String[] releases = { "5.0.7.0-b403a0a6069c", "5.0.7.0-SNAPSHOT", Dse51Fixtures.RELEASE_VERSION };
        for (int i = 0; i < releases.length; i++)
        {
            Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
            states.put(ApplicationState.RELEASE_VERSION, VersionedValue.unsafeMakeVersionedValue(releases[i], 1));
            sent.put(InetAddressAndPort.getByName("127.0.51." + (21 + i)),
                     new EndpointState(new HeartBeatState(1, 2), states));
        }
        GossipDigestAck ack = new GossipDigestAck(List.of(), sent);

        GossipDigestAck received;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            GossipDigestAck.serializer.serialize(ack, out, MessagingService.VERSION_3014);
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                received = GossipDigestAck.serializer.deserialize(in, MessagingService.VERSION_3014);
            }
        }
        assertThat(received.getEndpointStateMap()).hasSize(releases.length);
        for (EndpointState state : received.getEndpointStateMap().values())
        {
            String release = value(state, ApplicationState.RELEASE_VERSION);
            assertThat(release.replace("-SNAPSHOT", "")).as(release).matches(pre40);
        }
    }

    private static String value(EndpointState state, ApplicationState name)
    {
        VersionedValue value = state.getApplicationState(name);
        assertThat(value).as(name.name()).isNotNull();
        return value.value;
    }
}
