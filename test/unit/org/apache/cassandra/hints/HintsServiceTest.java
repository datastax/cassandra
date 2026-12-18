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
package org.apache.cassandra.hints;

import java.net.UnknownHostException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.codahale.metrics.Counter;
import com.datastax.driver.core.utils.MoreFutures;
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DurationSpec;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IFailureDetector;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallbacks;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.locator.AbstractNetworkTopologySnitch;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaLayout;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.MockMessagingService;
import org.apache.cassandra.net.MockMessagingSpy;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.AbstractWriteResponseHandler;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.hints.HintsTestUtil.*;
import static org.junit.Assert.assertEquals;

import org.awaitility.Awaitility;
import org.awaitility.core.ConditionFactory;

import static org.apache.cassandra.Util.dk;
import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_REWRITING_HINTS_ON_HOST_LEFT;
import static org.apache.cassandra.net.MockMessagingService.verb;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.HINT_RSP;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class HintsServiceTest
{
    private static final String KEYSPACE = "hints_service_test";
    private static final String TABLE = "table";
    private final MockFailureDetector failureDetector = new MockFailureDetector();
    private static TableMetadata metadata;
    private final AtomicBoolean isAlive = new AtomicBoolean(true);
    private final List<InetAddressAndPort> members = new ArrayList<>();

    @BeforeClass
    public static void defineSchema()
    {
        SKIP_REWRITING_HINTS_ON_HOST_LEFT.setBoolean(true);
        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                KeyspaceParams.simple(1),
                SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
    }

    @AfterClass
    public static void tearDown()
    {
        System.clearProperty(SKIP_REWRITING_HINTS_ON_HOST_LEFT.getKey());
    }

    @After
    public void cleanup()
    {
        MockMessagingService.cleanup();
        members.forEach(StorageService.instance.getTokenMetadata()::removeEndpoint);
        members.clear();
    }

    @Before
    public void reinstanciateService() throws Throwable
    {
        MessagingService.instance().inboundSink.clear();
        MessagingService.instance().outboundSink.clear();

        // Hint service has to know the endpoint version to be able to send the hints. Otherwise,
        // it wouldn't be able to make a decision whether to decode (rewrap) or not.
        MessagingService.instance().versions.set(
            HintsEndpointProvider.instance.endpointForHost(StorageService.instance.getLocalHostUUID()),
            MessagingService.current_version);

        if (!HintsService.instance.isShutDown())
        {
            HintsService.instance.shutdownBlocking();
            HintsService.instance.deleteAllHints();
        }

        isAlive.set(true);

        HintsService.instance = new HintsService(e -> isAlive.get());

        HintsService.instance.startDispatch();
    }

    @Test
    public void testHintsDroppedForUnknownHost()
    {
        // pause the scheduled dispatch before writing hints
        HintsService.instance.pauseDispatch();

        long totalHints = StorageMetrics.totalHints.getCount();

        // write 100 hints on disk for host that is not part of cluster
        UUID randomHost = UUID.randomUUID();
        int numHints = 100;

        HintsStore store = writeAndFlushHints(metadata, randomHost, numHints);
        assertTrue(store.hasFiles());

        // metrics should have been updated with number of create hints
        assertEquals(totalHints + numHints, StorageMetrics.totalHints.getCount());

        // re-enable dispatching
        HintsService.instance.resumeDispatch();

        // trigger a manual dispatching on host that is not part of cluster: hints should be dropped
        HintsService.instance.dispatcherExecutor().dispatch(store);
        ConditionFactory hints_dropped = Awaitility.await("Hints dropped");
        hints_dropped.atMost(30, TimeUnit.SECONDS);
        hints_dropped.untilAsserted(() ->
                                    assertEquals(totalHints + numHints,
                                                 StorageMetrics.totalHints.getCount())
        );
    }

    @Test
    public void testCountingCorruptedHints()
    {
        // pause the scheduled dispatch before writing hints
        HintsService.instance.pauseDispatch();
        try
        {
            long hintsOnDisk0 = HintsServiceMetrics.hintsOnDisk.getCount();
            long corruptedHintsOnDisk0 = HintsServiceMetrics.corruptedHintsOnDisk.getCount();

            UUID randomHost1 = UUID.randomUUID();
            UUID randomHost2 = UUID.randomUUID();
            int numHints = 10;

            HintsStore store1 = writeAndFlushHints(metadata, randomHost1, numHints);
            HintsStore store2 = writeAndFlushHints(metadata, randomHost2, numHints);

            HintsDescriptor desc1 = store1.poll();
            store1.markCorrupted(desc1);

            assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(hintsOnDisk0 + 20);
            assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isEqualTo(corruptedHintsOnDisk0 + 10);

            store1.deleteAllHints();
            store2.deleteAllHints();

            assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(hintsOnDisk0);
            assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isEqualTo(corruptedHintsOnDisk0);
        }
        finally
        {
            // re-enable dispatching
            HintsService.instance.resumeDispatch();
        }

    }

    @Test
    public void testDispatchHints() throws InterruptedException, ExecutionException
    {
        long cnt = StorageMetrics.totalHints.getCount();

        // create spy for hint messages
        MockMessagingSpy spy = sendHintsAndResponses(metadata, 100, -1);

        // metrics should have been updated with number of create hints
        assertEquals(cnt + 100, StorageMetrics.totalHints.getCount());

        // wait until hints have been send
        spy.interceptMessageOut(100).get();
        spy.interceptNoMsg(500, TimeUnit.MILLISECONDS).get();
    }

    @Test
    public void testDispatchedHintsDecodeAtConnectionVersion() throws Exception
    {
        // The hints file is written at the storage version, which a storage compatibility mode can keep below the
        // version of the connection the hints are sent on. The receiver decodes every hint at the connection version.
        assertDispatchedHintsDecodeAtConnectionVersion();
    }

    @Test
    public void testDispatchedHintsDecodeAtConnectionVersionOfOlderPeer() throws Exception
    {
        // A peer at VERSION_40 receives the hints on a connection at that version, verbatim when the file was written
        // at it, while the outbound connection still sizes every message at the current version.
        InetAddressAndPort peer = HintsEndpointProvider.instance.endpointForHost(StorageService.instance.getLocalHostUUID());
        int previousVersion = MessagingService.instance().versions.set(peer, MessagingService.VERSION_40);
        try
        {
            assertDispatchedHintsDecodeAtConnectionVersion();
        }
        finally
        {
            MessagingService.instance().versions.set(peer, previousVersion);
        }
    }

    private void assertDispatchedHintsDecodeAtConnectionVersion() throws Exception
    {
        UUID hostId = StorageService.instance.getLocalHostUUID();
        int connectionVersion = MessagingService.instance().versions.get(HintsEndpointProvider.instance.endpointForHost(hostId));
        int noOfHints = 10;

        Set<Class<?>> payloadTypes = ConcurrentHashMap.newKeySet();
        BlockingQueue<Object> received = new LinkedBlockingQueue<>();
        MockMessagingService.when(verb(HINT_REQ)).respond((Message<SerializableHintMessage> request, InetAddressAndPort to) -> {
            payloadTypes.add(request.payload.getClass());
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                // as OutboundConnections and OutboundConnection do, whatever the version of the connection
                request.serializedSize(MessagingService.current_version);
                HintMessage.serializer.serialize(request.payload, out, connectionVersion);
                received.add(HintMessage.serializer.deserialize(new DataInputBuffer(out.buffer(), false), connectionVersion).hint());
                return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
            }
            catch (Throwable t)
            {
                received.add(t);
                return null;
            }
        });

        writeHints(hostId, noOfHints);

        Set<String> keys = new HashSet<>();
        for (int i = 0; i < noOfHints; i++)
        {
            Object hint = received.poll(60, TimeUnit.SECONDS);
            assertThat(hint).isInstanceOf(Hint.class);
            PartitionUpdate update = ((Hint) hint).mutation.getPartitionUpdate(metadata);
            Row row = update.getRow(metadata.comparator.make("column0"));
            assertNotNull(row);
            assertEquals(ByteBufferUtil.bytes("value0"), row.getCell(metadata.getColumn(ByteBufferUtil.bytes("val"))).buffer());
            keys.add(ByteBufferUtil.string(update.partitionKey().getKey()));
        }
        assertEquals(noOfHints, keys.size());

        // the file's bytes are sent verbatim only when the file was written at the connection version
        boolean sentVerbatim = StorageCompatibilityMode.current().storageMessagingVersion() == connectionVersion;
        assertEquals(Collections.singleton(sentVerbatim ? HintMessage.Encoded.class : HintMessage.class), payloadTypes);
    }

    @Test
    public void testTransferHintsForDownHost() throws Exception
    {
        // only the transfer target is alive, the host the hints were written for is down
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);

        MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                   .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));
        HintsStore store = writeAndFlushHints(downHost, 100);
        assertTrue(store.hasFiles());

        // the transfer must not be aborted because the host the hints are for is down (HCD-473)
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        spy.interceptMessageOut(100).get(30, TimeUnit.SECONDS);
        assertFalse(store.hasFiles());
    }

    @Test
    public void testTransferHintsWrittenDuringTransfer() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);

        // this node keeps coordinating writes, and so writing hints, while the transfer runs: write some
        // while the first hint is in flight, into the buffer the transfer has to flush and close
        AtomicBoolean written = new AtomicBoolean();
        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            if (written.compareAndSet(false, true))
                writeHints(downHost, 50);
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 100);

        // the transfer completes only once every hint it sent was acknowledged, so the count is final here:
        // it delivers what it found when it started, and does not fail because of the hints written since
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
        assertEquals(100, delivered.get());

        // those are left for the next transfer, the one decommission runs once nothing coordinates writes any more
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        assertEquals(150, delivered.get());
        assertFalse(store.hasFiles());
        assertFalse(store.isWriting());
    }

    @Test
    public void testTransferNotFailedByHintsFilesClosedDuringTransfer() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost1 = addMember("127.0.0.2");
        UUID downHost2 = addMember("127.0.0.3");
        restartWithLiveHosts(target);

        // Whenever the transfer moves on to a store, give the other one a new file, as the dispatch trigger does
        // when it closes the writer of a live host's store: whichever store goes first, it has a file again once
        // the transfer is over. Do it twice per store, so that the old success criterion (no file left) fails
        // the first attempt and the retry too.
        Map<UUID, AtomicInteger> newFiles = ImmutableMap.of(downHost1, new AtomicInteger(), downHost2, new AtomicInteger());
        AtomicReference<UUID> current = new AtomicReference<>();
        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            UUID hinted = hostIdOf(message);
            if (!hinted.equals(current.getAndSet(hinted)))
            {
                UUID other = hinted.equals(downHost1) ? downHost2 : downHost1;
                if (newFiles.get(other).getAndIncrement() < 2)
                    writeAndFlushHints(other, 10);
            }
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        writeAndFlushHints(downHost1, 10);
        writeAndFlushHints(downHost2, 10);

        // the transfer succeeds although the store it went through first has a file again
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
        assertEquals(30, delivered.get());
        assertTrue(HintsService.instance.getCatalog().hasFiles());

        // and so does the next one; the third finds no new file and leaves nothing behind
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
        assertEquals(50, delivered.get());
        assertTrue(HintsService.instance.getCatalog().hasFiles());

        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
        assertEquals(60, delivered.get());
        assertFalse(HintsService.instance.getCatalog().hasFiles());
    }

    @Test
    public void testTransferWaitsForDispatchInFlight() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);
        HintsDispatchExecutor executor = HintsService.instance.dispatcherExecutor();
        // the held dispatch needs a delivery thread of its own next to the transfer's
        assertTrue(executor.getDispatcherCorePoolSize() >= 2);

        // Hold the dispatch of the target's own hints in flight: the transfer must wait for it before delivering
        // anything, or that dispatch could put a file it failed to deliver back after the transfer had found the
        // store empty. The held hints must not time out meanwhile, which would end that dispatch by itself.
        DurationSpec.LongMillisecondsBound savedTimeout = DatabaseDescriptor.getRawConfig().hints_request_timeout;
        DatabaseDescriptor.getRawConfig().hints_request_timeout = new DurationSpec.LongMillisecondsBound("60s");
        HintsStore targetStore = writeAndFlushHints(target, 10);
        writeAndFlushHints(downHost, 10);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger targetDelivered = new AtomicInteger();
        AtomicBoolean transferWaited = new AtomicBoolean(true);
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            if (hostIdOf(message).equals(target))
            {
                Uninterruptibles.awaitUninterruptibly(release);
                targetDelivered.incrementAndGet();
            }
            else if (targetDelivered.get() != 10 || executor.isScheduled(targetStore))
                transferWaited.set(false);
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });

        ExecutorService thread = Executors.newSingleThreadExecutor();
        try
        {
            executor.dispatch(targetStore);
            // transferHints() waits for the held dispatch on its caller's thread, once the transfer is registered
            java.util.concurrent.Future<Future> transfer = thread.submit(() -> HintsService.instance.transferHints(() -> target));
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(executor::isTransferring);
            release.countDown();
            transfer.get(30, TimeUnit.SECONDS).get(30, TimeUnit.SECONDS);
        }
        finally
        {
            release.countDown();
            thread.shutdownNow();
            DatabaseDescriptor.getRawConfig().hints_request_timeout = savedTimeout;
        }

        assertTrue(transferWaited.get());
        assertEquals(10, targetDelivered.get());
        assertFalse(HintsService.instance.getCatalog().hasFiles());
        assertFalse(executor.isTransferring());
    }

    @Test
    public void testNoDispatchScheduledDuringTransfer() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);
        HintsDispatchExecutor executor = HintsService.instance.dispatcherExecutor();

        // While the transfer runs, hints for the target itself are written and their dispatch is asked for, as the
        // trigger does for a live host: nothing is scheduled, they are left to the transfer, this one if it has
        // not gone past the target's store yet, else the next.
        AtomicInteger delivered = new AtomicInteger();
        AtomicBoolean asked = new AtomicBoolean();
        AtomicBoolean scheduled = new AtomicBoolean();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            if (asked.compareAndSet(false, true))
            {
                HintsStore targetStore = writeAndFlushHints(target, 10);
                executor.dispatch(targetStore);
                scheduled.set(executor.isScheduled(targetStore));
            }
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        writeAndFlushHints(downHost, 10);

        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        assertTrue(asked.get());
        assertFalse(scheduled.get());

        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        assertEquals(20, delivered.get());
        assertFalse(HintsService.instance.getCatalog().hasFiles());
    }

    @Test
    public void testTransferRetriesWithAnotherTargetWhenTargetLeft() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID leftTarget = UUID.randomUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target, leftTarget);

        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 100);

        // the first target cannot be resolved any more: the hints must neither be dropped nor rewritten for it,
        // the transfer retries with the next target (after its 10 seconds delay)
        AtomicInteger targets = new AtomicInteger();
        HintsService.instance.transferHints(() -> targets.getAndIncrement() == 0 ? leftTarget : target).get(60, TimeUnit.SECONDS);

        assertEquals(2, targets.get());
        assertEquals(100, delivered.get());
        assertFalse(store.hasFiles());
        assertFalse(HintsService.instance.dispatcherExecutor().isTransferring());
    }

    @Test
    public void testTransferRetriesWhenTargetVersionIsUnknown() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID unknownTarget = addMember("127.0.0.3");
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target, unknownTarget);
        MessagingService.instance().versions.reset(HintsEndpointProvider.instance.endpointForHost(unknownTarget));

        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 100);

        // the messaging version of the first target is not known: a failure, and the file must go back to the
        // store, so that the retry with the next target finds it
        AtomicInteger targets = new AtomicInteger();
        HintsService.instance.transferHints(() -> targets.getAndIncrement() == 0 ? unknownTarget : target).get(60, TimeUnit.SECONDS);

        assertEquals(2, targets.get());
        assertEquals(100, delivered.get());
        assertFalse(store.hasFiles());
    }

    @Test
    public void testTransferSkipsCorruptedFile() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);

        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 10);
        HintsDescriptor corrupted = store.poll();
        store.offerFirst(corrupted);
        writeAndFlushHints(downHost, 10);
        File file = corrupted.file(DatabaseDescriptor.getHintsDirectory());
        Files.write(file.toPath(), new byte[(int) file.length()]);

        // a corrupted file can be transferred by no one: it is set aside, and the transfer carries on with the next
        // file within the same attempt (a retry asks the supplier again)
        AtomicInteger targets = new AtomicInteger();
        HintsService.instance.transferHints(() -> { targets.incrementAndGet(); return target; }).get(30, TimeUnit.SECONDS);

        assertEquals(1, targets.get());
        assertEquals(10, delivered.get());
        assertFalse(store.hasFiles());
        assertEquals(1, store.getCorruptedFilesNum());
    }

    @Test
    public void testTransferWaitsForRunningTransfer() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        restartWithLiveHosts(target);

        // hold the first transfer at its first deliveries
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            Uninterruptibles.awaitUninterruptibly(release);
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore store = writeAndFlushHints(downHost, 10);
        Future first = HintsService.instance.transferHints(() -> target);

        // A decommission retried while the transfer of the previous attempt still runs waits for it, rather than
        // running a second transfer alongside or refusing. The wait on the first transfer is the only wait on the
        // second call's way, hence the thread state check.
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread second = new Thread(() -> {
            try
            {
                HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);
            }
            catch (Throwable t)
            {
                failure.set(t);
            }
        });
        try
        {
            second.start();
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> second.getState() == Thread.State.WAITING);
            assertEquals(0, delivered.get());
            release.countDown();
            first.get(30, TimeUnit.SECONDS);
            second.join(TimeUnit.SECONDS.toMillis(30));
        }
        finally
        {
            release.countDown();
        }

        assertFalse(second.isAlive());
        assertNull(failure.get());
        assertEquals(10, delivered.get());
        assertFalse(store.hasFiles());
        assertFalse(HintsService.instance.dispatcherExecutor().isTransferring());
    }

    @Test
    public void testTransferDropsHintsForLeftHost() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        UUID downHost = addMember("127.0.0.2");
        UUID leftHost = UUID.randomUUID();
        restartWithLiveHosts(target);

        AtomicInteger delivered = new AtomicInteger();
        MockMessagingService.when(verb(HINT_REQ)).respond((message, to) -> {
            delivered.incrementAndGet();
            return Message.internalResponse(HINT_RSP, NoPayload.noPayload);
        });
        HintsStore downStore = writeAndFlushHints(downHost, 10);
        HintsStore leftStore = writeAndFlushHints(leftHost, 100);

        // hints for a host that left are not handed to the target, which could never dispatch them: with
        // SKIP_REWRITING_HINTS_ON_HOST_LEFT set they are dropped, as their own dispatch would
        HintsService.instance.transferHints(() -> target).get(30, TimeUnit.SECONDS);

        assertEquals(10, delivered.get());
        assertFalse(downStore.hasFiles());
        assertFalse(leftStore.hasFiles());
    }

    @Test
    public void testTransferWithNoHints() throws Exception
    {
        UUID target = StorageService.instance.getLocalHostUUID();
        restartWithLiveHosts(target);

        // nothing to transfer: done at once, no target is even looked up
        HintsService.instance.transferHints(() -> { throw new AssertionError("no target needed"); }).get(5, TimeUnit.SECONDS);
        assertFalse(HintsService.instance.dispatcherExecutor().isTransferring());
    }

    /**
     * Registers a member of the cluster hints can be written for: a host the endpoint provider resolves, unlike
     * a random host id, which is a host that left. Whether it is alive is up to the liveness predicate.
     */
    private UUID addMember(String address) throws UnknownHostException
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByName(address);
        UUID hostId = UUID.randomUUID();
        TokenMetadata tokenMetadata = StorageService.instance.getTokenMetadata();
        tokenMetadata.updateHostId(hostId, endpoint);
        tokenMetadata.updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), endpoint);
        members.add(endpoint);
        return hostId;
    }

    private void restartWithLiveHosts(UUID... liveHosts) throws Exception
    {
        Set<UUID> live = ImmutableSet.copyOf(liveHosts);
        HintsService.instance.shutdownBlocking();
        HintsService.instance = new HintsService(live::contains);
        HintsService.instance.startDispatch();
    }

    private static UUID hostIdOf(Message<?> message)
    {
        return message.payload instanceof HintMessage ? ((HintMessage) message.payload).hostId
                                                      : ((HintMessage.Encoded) message.payload).hostId();
    }

    @Test
    public void testPauseAndResume() throws InterruptedException, ExecutionException
    {
        HintsService.instance.pauseDispatch();

        // create spy for hint messages
        MockMessagingSpy spy = sendHintsAndResponses(metadata, 100, -1);

        // we should not send any hints while paused
        ListenableFuture<Boolean> noMessagesWhilePaused = spy.interceptNoMsg(15, TimeUnit.SECONDS);
        Futures.addCallback(noMessagesWhilePaused, new MoreFutures.SuccessCallback<Boolean>()
        {
            public void onSuccess(@Nullable Boolean aBoolean)
            {
                HintsService.instance.resumeDispatch();
            }
        }, MoreExecutors.directExecutor());

        Futures.allAsList(
                noMessagesWhilePaused,
                spy.interceptMessageOut(100),
                spy.interceptNoMsg(200, TimeUnit.MILLISECONDS)
        ).get();
    }

    @Test
    public void testPageRetry() throws InterruptedException, ExecutionException, TimeoutException
    {
        // create spy for hint messages, but only create responses for 5 hints
        MockMessagingSpy spy = sendHintsAndResponses(metadata, 20, 5);

        Futures.allAsList(
                // the dispatcher will always send all hints within the current page
                // and only wait for the acks before going to the next page
                spy.interceptMessageOut(20),
                spy.interceptNoMsg(200, TimeUnit.MILLISECONDS),

                // next tick will trigger a retry of the same page as we only replied with 5/20 acks
                spy.interceptMessageOut(20)
        ).get();

        // marking the destination node as dead should stop sending hints
        isAlive.set(false);
        spy.interceptNoMsg(20, TimeUnit.SECONDS).get();
    }

    @Test
    public void testPageSeek() throws InterruptedException, ExecutionException
    {
        // create spy for hint messages, stop replying after 12k (should be on 3rd page)
        MockMessagingSpy spy = sendHintsAndResponses(metadata, 20000, 12000);

        // At this point the dispatcher will constantly retry the page we stopped acking,
        // thus we receive the same hints from the page multiple times and in total more than
        // all written hints. Lets just consume them for a while and then pause the dispatcher.
        spy.interceptMessageOut(22000).get();
        HintsService.instance.pauseDispatch();
        Thread.sleep(1000);

        // verify that we have a dispatch offset set for the page we're currently stuck at
        HintsStore store = HintsService.instance.getCatalog().get(StorageService.instance.getLocalHostUUID());
        HintsDescriptor descriptor = store.poll();
        store.offerFirst(descriptor); // add again for cleanup during re-instanciation
        InputPosition dispatchOffset = store.getDispatchOffset(descriptor);
        assertTrue(dispatchOffset != null);
        assertTrue(((ChecksummedDataInput.Position) dispatchOffset).sourcePosition > 0);
    }

    @Test
    public void testDeleteHintsForEndpoint() throws UnknownHostException
    {
        int numHints = 10;
        TokenMetadata tokenMeta = StorageService.instance.getTokenMetadata();
        InetAddressAndPort endpointToDeleteHints = InetAddressAndPort.getByName("1.1.1.1");
        UUID hostIdToDeleteHints = UUID.randomUUID();
        tokenMeta.updateHostId(hostIdToDeleteHints, endpointToDeleteHints);
        InetAddressAndPort anotherEndpoint = InetAddressAndPort.getByName("1.1.1.2");
        UUID anotherHostId = UUID.randomUUID();
        tokenMeta.updateHostId(anotherHostId, anotherEndpoint);

        HintsStore storeToDeleteHints = writeAndFlushHints(metadata, hostIdToDeleteHints, numHints);
        assertTrue(storeToDeleteHints.hasFiles());
        HintsStore anotherStore = writeAndFlushHints(metadata, anotherHostId, numHints);
        assertTrue(anotherStore.hasFiles());
        assertThat(HintsService.instance.getTotalFilesNum()).isEqualTo(2);
        assertThat(HintsService.instance.getCorruptedFilesNum()).isEqualTo(0);
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(20);
        assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isZero();

        HintsService.instance.deleteAllHintsForEndpoint(endpointToDeleteHints);
        assertFalse(storeToDeleteHints.hasFiles());
        assertTrue(anotherStore.hasFiles());
        assertTrue(HintsService.instance.getCatalog().hasFiles());
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(10);
        assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isZero();

        HintsService.instance.deleteAllHints();
        assertEquals(0, HintsService.instance.getTotalHintsSize());
        assertFalse(anotherStore.hasFiles());
        assertThat(HintsServiceMetrics.hintsOnDisk.getCount()).isEqualTo(0);
        assertThat(HintsServiceMetrics.corruptedHintsOnDisk.getCount()).isZero();
    }

    @Test
    public void testReplayWaitsForWriteAffinity() throws Exception
    {
        UUID hostId = StorageService.instance.getLocalHostUUID();
        InetAddressAndPort endpoint = HintsEndpointProvider.instance.endpointForHost(hostId);
        IEndpointSnitch savedSnitch = DatabaseDescriptor.getEndpointSnitch();

        try
        {
            DatabaseDescriptor.setEndpointSnitch(new WriteAffinityExcludingSnitch(endpoint));
            HintsStore store = writeAndFlushHints(hostId, 1);
            MockMessagingSpy spy = MockMessagingService.when(verb(HINT_REQ))
                                                       .respond(Message.internalResponse(HINT_RSP, NoPayload.noPayload));

            HintsService.instance.dispatcherExecutor().dispatch(store).get();
            spy.interceptNoMsg(500, TimeUnit.MILLISECONDS).get();
            assertTrue(store.hasFiles());

            DatabaseDescriptor.setEndpointSnitch(savedSnitch);
            HintsService.instance.dispatcherExecutor().dispatch(store).get();
            spy.interceptMessageOut(1).get();
            assertFalse(store.hasFiles());
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(savedSnitch);
        }
    }

    private static class WriteAffinityExcludingSnitch extends AbstractNetworkTopologySnitch
    {
        private final InetAddressAndPort excluded;

        WriteAffinityExcludingSnitch(InetAddressAndPort excluded)
        {
            this.excluded = excluded;
        }

        public String getRack(InetAddressAndPort endpoint)
        {
            return "rack1";
        }

        public String getDatacenter(InetAddressAndPort endpoint)
        {
            return "datacenter1";
        }

        @Override
        public Predicate<InetAddressAndPort> filterByAffinityForWrites(String keyspace)
        {
            return endpoint -> !endpoint.equals(excluded);
        }
    }

    private MockMessagingSpy sendHintsAndResponses(TableMetadata ignored, int noOfHints, int noOfResponses)
    {
        return sendHintsAndResponses(noOfHints, noOfResponses);
    }

    private MockMessagingSpy sendHintsAndResponses(int noOfHints, int noOfResponses)
    {
        // create spy for hint messages, but only create responses for noOfResponses hints
        Message<NoPayload> message = Message.internalResponse(HINT_RSP, NoPayload.noPayload);

        MockMessagingSpy spy;
        if (noOfResponses != -1)
        {
            spy = MockMessagingService.when(verb(HINT_REQ)).respondN(message, noOfResponses);
        }
        else
        {
            spy = MockMessagingService.when(verb(HINT_REQ)).respond(message);
        }

        writeHints(StorageService.instance.getLocalHostUUID(), noOfHints);
        return spy;
    }

    private HintsStore writeAndFlushHints(TableMetadata ignored, UUID hostId, int noOfHints)
    {
        return writeAndFlushHints(hostId, noOfHints);
    }

    private HintsStore writeAndFlushHints(UUID hostId, int noOfHints)
    {
        writeHints(hostId, noOfHints);
        HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId));

        // close the write so hints are available for dispatching
        HintsStore store = HintsService.instance.getCatalog().get(hostId);
        store.closeWriter();

        return store;
    }

    private void writeHints(UUID hostId, int noOfHints)
    {
        // create and write noOfHints using service
        for (int i = 0; i < noOfHints; i++)
        {
            long now = System.currentTimeMillis();
            DecoratedKey dkey = dk(String.valueOf(i));
            TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, dkey).timestamp(now);
            builder.row("column0").add("val", "value0");
            Hint hint = Hint.create(builder.buildAsMutation(), now);
            HintsService.instance.write(hostId, hint);
        }
    }

    /**
     * In the DSE 5.1 storage mode a hint re-addressed to all the replicas of its token (a hint of a host that left)
     * that the mode's hints files cannot hold, a deletion time past 2038, is refused and counted, for all of them.
     */
    @Test
    public void testWriteForAllReplicasRefusedInTheDse51Mode() throws Exception
    {
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.4");
        UUID peerHostId = UUID.randomUUID();
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused", "name");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        long initialHints = StorageMetrics.totalHints.getCount();
        // the hint stored outside the mode stays on disk
        HintsService.instance.pauseDispatch();
        try
        {
            tokens.updateNormalToken(mutation.key().getToken(), peer);
            tokens.updateHostId(peerHostId, peer);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            HintsService.instance.writeForAllReplicas(Hint.create(mutation, FBUtilities.now().toEpochMilli()));
            assertEquals(refusedBefore + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
            assertEquals(initialHints, StorageMetrics.totalHints.getCount());
            assertEquals(0, HintsService.instance.getTotalHintsSize(peerHostId));

            // the same hint outside the mode is stored for the replica
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.writeForAllReplicas(Hint.create(mutation, FBUtilities.now().toEpochMilli()));
            assertEquals(initialHints + 1, StorageMetrics.totalHints.getCount());
            assertEquals(refusedBefore + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            tokens.removeEndpoint(peer);
        }
    }

    /**
     * In the DSE 6 storage modes, whose hints files are of version 1 too, a hint those files cannot hold (a deletion
     * time past 2038) is refused and counted under its own name, for all its targets; DSE 5.1's counter is not.
     */
    @Test
    public void testWriteForAllReplicasRefusedInTheDse6Modes() throws Exception
    {
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.7");
        UUID peerHostId = UUID.randomUUID();
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused in DSE 6", "name");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long dse51Before = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        long initialHints = StorageMetrics.totalHints.getCount();
        HintsService.instance.pauseDispatch();
        try
        {
            tokens.updateNormalToken(mutation.key().getToken(), peer);
            tokens.updateHostId(peerHostId, peer);
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                                 StorageCompatibilityMode.DSE_6_9 })
            {
                long dse6Before = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT_DSE6);
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                assertNotNull(HintsService.instance.refusal(mutation));
                HintsService.instance.writeForAllReplicas(Hint.create(mutation, FBUtilities.now().toEpochMilli()));
                assertEquals(mode.name(), dse6Before + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT_DSE6));
            }
            assertEquals(dse51Before, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
            assertEquals(initialHints, StorageMetrics.totalHints.getCount());
            assertEquals(0, HintsService.instance.getTotalHintsSize(peerHostId));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            tokens.removeEndpoint(peer);
        }
    }

    /**
     * In the DSE 5.1 storage mode a write at ANY whose hint the mode's hints files cannot hold (a deletion time past
     * 2038) is not answered by the hint: the hint is refused and counted, neither counted as created nor taken as the
     * write, which then times out as no write took place; outside the mode the same hint is taken as the write.
     */
    @Test
    public void testWriteAtAnyNotAnsweredByARefusedHintInTheDse51Mode() throws Exception
    {
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.6");
        UUID peerHostId = UUID.randomUUID();
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused at any", "name");
        String createdName = "Hints_created-" + peer.toString().replace(':', '.');
        Counter created = CassandraMetricsRegistry.Metrics.counter(new DefaultNameFactory("HintsService")
                                                                   .createMetricName(createdName));
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
        HintsService.instance.pauseDispatch();
        try
        {
            Token token = mutation.key().getToken();
            tokens.updateNormalToken(token, peer);
            tokens.updateHostId(peerHostId, peer);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            long createdBefore = created.getCount();
            AbstractWriteResponseHandler<IMutation> refused = submitHintAtAny(mutation, peer, token);
            assertEquals(refusedBefore + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
            assertEquals(0, refused.ackCount());
            assertEquals(createdBefore, created.getCount());

            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            AbstractWriteResponseHandler<IMutation> stored = submitHintAtAny(mutation, peer, token);
            assertEquals(1, stored.ackCount());
            assertEquals(createdBefore + 1, created.getCount());
            assertEquals(refusedBefore + 1, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            tokens.removeEndpoint(peer);
        }
    }

    /**
     * The hint of a write at ANY whose replica left the ring before the hint task ran is stored for no one, and the
     * hint task acknowledges the write, though {@link HintsService#tryWrite} reports a hint for no target as not
     * stored.
     */
    @Test
    public void testWriteAtAnyToAReplicaNoLongerInTheRingIsAcknowledged() throws Exception
    {
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.7");
        Mutation mutation = new RowUpdateBuilder(metadata, FBUtilities.timestampMicros(), "not in the ring")
                            .clustering("column").add("val", "value").build();
        long hints = StorageMetrics.totalHints.getCount();
        HintsService.instance.pauseDispatch();
        try
        {
            Token token = mutation.key().getToken();
            // a token but no host id: the peer is no longer part of the ring for the hint task
            tokens.updateNormalToken(token, peer);
            AbstractWriteResponseHandler<IMutation> handler = submitHintAtAny(mutation, peer, token);
            assertEquals(1, handler.ackCount());
            assertEquals(hints, StorageMetrics.totalHints.getCount());
        }
        finally
        {
            tokens.removeEndpoint(peer);
        }
    }

    /**
     * In the DSE storage modes a write at ANY to a replica that is down, whose hint the mode's hints files cannot hold,
     * times out: the coordinator's fallback for a write at ANY that timed out does not take the refused hint as the
     * write either; outside the modes the same write succeeds with its hint stored.
     */
    @Test
    public void testMutateAtAnyWithARefusedHintTimesOutInTheDseModes() throws Exception
    {
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.7");
        UUID peerHostId = UUID.randomUUID();
        Mutation mutation = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                         CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                         "refused at any by mutate", "name");
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long writeTimeout = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.MILLISECONDS);
        HintsService.instance.pauseDispatch();
        try
        {
            tokens.updateNormalToken(mutation.key().getToken(), peer);
            tokens.updateHostId(peerHostId, peer);
            DatabaseDescriptor.setWriteRpcTimeout(1000);
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_5_1,
                                                                                 StorageCompatibilityMode.DSE_6_8,
                                                                                 StorageCompatibilityMode.DSE_6_9 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                long hintsBefore = StorageMetrics.totalHints.getCount();
                assertThatThrownBy(() -> mutateAtAny(mutation)).as(mode.name())
                                                               .isInstanceOf(WriteTimeoutException.class);
                assertEquals(mode.name(), hintsBefore, StorageMetrics.totalHints.getCount());
            }

            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            long hintsBefore = StorageMetrics.totalHints.getCount();
            mutateAtAny(mutation);
            assertEquals(hintsBefore + 1, StorageMetrics.totalHints.getCount());
        }
        finally
        {
            DatabaseDescriptor.setWriteRpcTimeout(writeTimeout);
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            tokens.removeEndpoint(peer);
        }
    }

    /**
     * In the DSE 5.1 storage mode a write at ANY of two mutations, one acknowledged by its replica whose hint the
     * mode's hints files cannot hold, the other to a live replica that does not answer, succeeds with the second one
     * hinted. Outside the mode the coordinator's fallback hints both.
     */
    @Test
    public void testMutateAtAnyWithAnAcknowledgedRefusedHintHintsTheOtherInTheDse51Mode() throws Exception
    {
        TokenMetadata tokens = StorageService.instance.getTokenMetadata();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        UUID peerHostId = UUID.randomUUID();
        Mutation acknowledged = RowUpdateBuilder.deleteRowAt(metadata, FBUtilities.timestampMicros(),
                                                             CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L,
                                                             "acknowledged at any", "name");
        Mutation silent = new RowUpdateBuilder(metadata, FBUtilities.timestampMicros(), "silent at any")
                          .clustering("column").add("val", "value").build();
        StorageCompatibilityMode storageBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        long writeTimeout = DatabaseDescriptor.getWriteRpcTimeout(TimeUnit.MILLISECONDS);
        HintsService.instance.pauseDispatch();
        try
        {
            // the peer takes the token of each key: this node's own token is random, and a key in its range would be
            // written locally and never hinted
            tokens.updateNormalTokens(List.of(acknowledged.key().getToken(), silent.key().getToken()), peer);
            tokens.updateHostId(peerHostId, peer);
            for (Mutation mutation : List.of(acknowledged, silent))
                assertEquals(mutation.key().toString(), Collections.singleton(peer),
                             ReplicaLayout.forTokenWriteLiveAndDown(Keyspace.open(KEYSPACE), mutation.key().getToken())
                                          .all()
                                          .endpoints());
            Gossiper.instance.initializeNodeUnsafe(peer, peerHostId, 1);
            assertTrue(IFailureDetector.instance.isAlive(peer));
            // the replica acknowledges the first mutation and never answers for the second, whose callback does not
            // expire either, so that only the write's own timeout hints it
            MessagingService.instance().outboundSink.add((message, to) -> {
                if (!to.equals(peer))
                    return true;
                RequestCallbacks.CallbackInfo info = MessagingService.instance().callbacks.remove(message.id(), to);
                if (message.payload == acknowledged)
                    info.callback.onResponse(Message.synthetic(peer, Verb.MUTATION_RSP, NoPayload.noPayload));
                return false;
            });
            DatabaseDescriptor.setWriteRpcTimeout(1000);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            assertNotNull(HintsService.instance.refusal(acknowledged));
            long hintsBefore = StorageMetrics.totalHints.getCount();
            long refusedBefore = DseCompatRefusals.count(Dse51Hints.REFUSED_HINT);
            long inProgress = StorageMetrics.totalHintsInProgress.getCount();

            mutateAtAny(List.of(acknowledged, silent));
            Awaitility.await().atMost(30, TimeUnit.SECONDS)
                      .until(() -> StorageMetrics.totalHintsInProgress.getCount() == inProgress);
            assertEquals(hintsBefore + 1, StorageMetrics.totalHints.getCount());
            assertEquals(refusedBefore, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            mutateAtAny(List.of(acknowledged, silent));
            Awaitility.await().atMost(30, TimeUnit.SECONDS)
                      .until(() -> StorageMetrics.totalHintsInProgress.getCount() == inProgress);
            assertEquals(hintsBefore + 3, StorageMetrics.totalHints.getCount());
            assertEquals(refusedBefore, DseCompatRefusals.count(Dse51Hints.REFUSED_HINT));
        }
        finally
        {
            DatabaseDescriptor.setWriteRpcTimeout(writeTimeout);
            DatabaseDescriptor.setStorageCompatibilityMode(storageBefore);
            MessagingService.instance().outboundSink.clear();
            HintsService.instance.deleteAllHintsForEndpoint(peer);
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(peer));
            tokens.removeEndpoint(peer);
        }
    }

    private static void mutateAtAny(Mutation mutation)
    {
        mutateAtAny(Collections.singletonList(mutation));
    }

    private static void mutateAtAny(List<Mutation> mutations)
    {
        StorageProxy.mutate(mutations, ConsistencyLevel.ANY, Dispatcher.RequestTime.forImmediateExecution(),
                            ClientRequestsMetricsProvider.instance.metrics(KEYSPACE), ClientState.forInternalCalls());
    }

    /** Submits the hint of a write at ANY to the replica, as the write's coordinator does, and waits for its task. */
    private static AbstractWriteResponseHandler<IMutation> submitHintAtAny(Mutation mutation, InetAddressAndPort peer,
                                                                           Token token)
    {
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(keyspace, ConsistencyLevel.ANY, token, ReplicaPlans.writeAll);
        AbstractWriteResponseHandler<IMutation> handler =
        keyspace.getReplicationStrategy().getWriteResponseHandler(plan, null, WriteType.SIMPLE, null,
                                                                  Dispatcher.RequestTime.forImmediateExecution());
        long inProgress = StorageMetrics.totalHintsInProgress.getCount();
        StorageProxy.submitHint(mutation, ReplicaUtils.full(peer, token), handler);
        Awaitility.await().atMost(30, TimeUnit.SECONDS)
                  .until(() -> StorageMetrics.totalHintsInProgress.getCount() == inProgress);
        return handler;
    }
}
