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

package org.apache.cassandra.gms;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusFormat;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class EndpointStateTest
{
    public volatile VersionedValue.VersionedValueFactory valueFactory =
        new VersionedValue.VersionedValueFactory(DatabaseDescriptor.getPartitioner());

    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testMultiThreadedReadConsistency() throws InterruptedException
    {
        for (int i = 0; i < 500; i++)
            innerTestMultiThreadedReadConsistency();
    }

    /**
     * Test that a thread reading values whilst they are updated by another thread will
     * not see an entry unless it sees the entry previously added as well, even though
     * we are accessing the map via an iterator backed by the underlying map. This
     * works because EndpointState copies the map each time values are added.
     */
    private void innerTestMultiThreadedReadConsistency() throws InterruptedException
    {
        final Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
        final List<Token> tokens = Collections.singletonList(token);
        final HeartBeatState hb = new HeartBeatState(0);
        final EndpointState state = new EndpointState(hb);
        final AtomicInteger numFailures = new AtomicInteger();

        Thread t1 = new Thread(new Runnable()
        {
            public void run()
            {
                state.addApplicationState(ApplicationState.TOKENS, valueFactory.tokens(tokens));
                state.addApplicationState(ApplicationState.STATUS_WITH_PORT, valueFactory.normal(tokens));
            }
        });

        Thread t2 = new Thread(new Runnable()
        {
            public void run()
            {
                for (int i = 0; i < 50; i++)
                {
                    Map<ApplicationState, VersionedValue> values = new EnumMap<>(ApplicationState.class);
                    for (Map.Entry<ApplicationState, VersionedValue> entry : state.states())
                        values.put(entry.getKey(), entry.getValue());

                    if (values.containsKey(ApplicationState.STATUS_WITH_PORT) && !values.containsKey(ApplicationState.TOKENS))
                    {
                        numFailures.incrementAndGet();
                        System.out.println(String.format("Failed: %s", values));
                    }
                }
            }
        });

        t1.start();
        t2.start();

        t1.join();
        t2.join();

        assertTrue(numFailures.get() == 0);
    }

    @Test
    public void testMultiThreadWriteConsistency() throws InterruptedException, UnknownHostException
    {
        for (int i = 0; i < 500; i++)
            innerTestMultiThreadWriteConsistency();
    }

    /**
     * Test that two threads can update the state map concurrently.
     */
    private void innerTestMultiThreadWriteConsistency() throws InterruptedException, UnknownHostException
    {
        final Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
        final List<Token> tokens = Collections.singletonList(token);
        final InetAddress ip = InetAddress.getByAddress(null, new byte[] { 127, 0, 0, 1});
        final UUID hostId = UUID.randomUUID();
        final HeartBeatState hb = new HeartBeatState(0);
        final EndpointState state = new EndpointState(hb);

        Thread t1 = new Thread(new Runnable()
        {
            public void run()
            {
                Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
                states.put(ApplicationState.TOKENS, valueFactory.tokens(tokens));
                states.put(ApplicationState.STATUS_WITH_PORT, valueFactory.normal(tokens));
                state.addApplicationStates(states);
            }
        });

        Thread t2 = new Thread(new Runnable()
        {
            public void run()
            {
                Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
                states.put(ApplicationState.INTERNAL_IP, valueFactory.internalIP(ip));
                states.put(ApplicationState.HOST_ID, valueFactory.hostId(hostId));
                state.addApplicationStates(states);
            }
        });

        t1.start();
        t2.start();

        t1.join();
        t2.join();

        Set<Map.Entry<ApplicationState, VersionedValue>> states = state.states();
        assertEquals(4, states.size());

        Map<ApplicationState, VersionedValue> values = new EnumMap<>(ApplicationState.class);
        for (Map.Entry<ApplicationState, VersionedValue> entry : states)
            values.put(entry.getKey(), entry.getValue());

        assertTrue(values.containsKey(ApplicationState.STATUS_WITH_PORT));
        assertTrue(values.containsKey(ApplicationState.TOKENS));
        assertTrue(values.containsKey(ApplicationState.INTERNAL_IP));
        assertTrue(values.containsKey(ApplicationState.HOST_ID));
    }

    @Test
    public void testCCReleaseVersion() throws IOException
    {
        String versionString = "4.0.11.0-0b982c438bfc";
        String c3safeVersionString = "4.0.11.0";
        VersionedValue releaseVersion = valueFactory.releaseVersion(versionString);

        assertEquals(versionString, EndpointState.serializerFilterValue(ApplicationState.RELEASE_VERSION, releaseVersion, MessagingService.VERSION_40).value);
        assertEquals(c3safeVersionString, EndpointState.serializerFilterValue(ApplicationState.RELEASE_VERSION, releaseVersion, MessagingService.VERSION_3014).value);

        HeartBeatState hb = new HeartBeatState(0);
        EndpointState state = new EndpointState(hb);
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.RELEASE_VERSION, releaseVersion);
        state.addApplicationStates(states);
        assertEquals(versionString, state.getApplicationState(ApplicationState.RELEASE_VERSION).value);

        DataOutputBuffer buffer = new DataOutputBuffer();
        EndpointState.serializer.serialize(state, buffer, MessagingService.VERSION_40);
        DataInputBuffer input = new DataInputBuffer(buffer.buffer(), false);
        EndpointState deserializedCurrent = EndpointState.serializer.deserialize(input, MessagingService.VERSION_40);
        assertEquals(versionString, deserializedCurrent.getApplicationState(ApplicationState.RELEASE_VERSION).value);

        // the DSE 6 mode, with DSE's ordinals; DSE_5_1 is covered below
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            buffer = new DataOutputBuffer();
            EndpointState.serializer.serialize(state, buffer, MessagingService.VERSION_3014);
            input = new DataInputBuffer(buffer.buffer(), false);
            EndpointState deserializedOld = EndpointState.serializer.deserialize(input, MessagingService.VERSION_3014);
            assertEquals(c3safeVersionString, deserializedOld.getApplicationState(ApplicationState.RELEASE_VERSION).value);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testCCReleaseVersionForDse51Peers() throws IOException
    {
        String versionString = "5.0.7.0-b403a0a6069c";
        Map<String, Index.Status> statuses = Map.of("ks.idx", Index.Status.BUILD_SUCCEEDED);
        String compact = IndexStatusFormat.toSerializedFormat(statuses);
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.RELEASE_VERSION, VersionedValue.unsafeMakeVersionedValue(versionString, 3));
        states.put(ApplicationState.INDEX_STATUS, VersionedValue.unsafeMakeVersionedValue(compact, 4));
        EndpointState state = new EndpointState(new HeartBeatState(1, 2), states);

        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try
        {
            EndpointState old = roundTrip(state, MessagingService.VERSION_3014);
            assertEquals("5.0.7.0", old.getApplicationState(ApplicationState.RELEASE_VERSION).value);
            assertEquals(3, old.getApplicationState(ApplicationState.RELEASE_VERSION).version);
            assertEquals(IndexStatusFormat.toLegacySerializedFormat(statuses),
                         old.getApplicationState(ApplicationState.INDEX_STATUS).value);

            // nothing to strip
            Map<ApplicationState, VersionedValue> snapshot = new EnumMap<>(ApplicationState.class);
            String snapshotVersion = "5.0.7.0-SNAPSHOT";
            snapshot.put(ApplicationState.RELEASE_VERSION, VersionedValue.unsafeMakeVersionedValue(snapshotVersion, 3));
            old = roundTrip(new EndpointState(new HeartBeatState(1, 2), snapshot), MessagingService.VERSION_3014);
            assertEquals(snapshotVersion, old.getApplicationState(ApplicationState.RELEASE_VERSION).value);

            EndpointState current = roundTrip(state, MessagingService.VERSION_40);
            assertEquals(versionString, current.getApplicationState(ApplicationState.RELEASE_VERSION).value);
            current = roundTrip(state, MessagingService.VERSION_DS_20);
            assertEquals(versionString, current.getApplicationState(ApplicationState.RELEASE_VERSION).value);
            assertEquals(compact, current.getApplicationState(ApplicationState.INDEX_STATUS).value);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    private static EndpointState roundTrip(EndpointState state, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            EndpointState.serializer.serialize(state, out, version);
            assertEquals(EndpointState.serializer.serializedSize(state, version), out.getLength());
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                return EndpointState.serializer.deserialize(in, version);
            }
        }
    }
}
