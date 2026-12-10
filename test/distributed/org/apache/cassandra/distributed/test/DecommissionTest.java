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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import org.apache.cassandra.batchlog.Batch;
import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamState;
import org.apache.cassandra.utils.concurrent.Future;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static java.util.concurrent.TimeUnit.DAYS;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.db.SystemKeyspace.BootstrapState.COMPLETED;
import static org.apache.cassandra.db.SystemKeyspace.BootstrapState.DECOMMISSIONED;
import static org.apache.cassandra.db.SystemKeyspace.TRANSFERRED_RANGES_V2;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;
import static org.apache.cassandra.distributed.test.ring.BootstrapTest.populate;
import static org.apache.cassandra.service.StorageService.Mode.DECOMMISSION_FAILED;
import static org.apache.cassandra.service.StorageService.Mode.NORMAL;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.FBUtilities.getBroadcastAddressAndPort;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class DecommissionTest extends TestBaseImpl
{
    @Test
    public void testDecommission() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP)
                                                                       .with(NETWORK))
                                           .withInstanceInitializer(DecommissionTest.BB::install)
                                           .start()))
        {
            IInvokableInstance instance = cluster.get(1);

            instance.runOnInstance(() -> {

                assertEquals(COMPLETED.name(), StorageService.instance.getBootstrapState());

                // pretend that decommissioning has failed in the middle

                try
                {
                    StorageService.instance.decommission(true);
                    fail("the first attempt to decommission should fail");
                }
                catch (Throwable t)
                {
                    assertEquals("simulated error in prepareUnbootstrapStreaming", t.getMessage());
                }

                assertFalse(StorageService.instance.isDecommissioning());
                assertTrue(StorageService.instance.isDecommissionFailed());

                // still COMPLETED, nothing has changed
                assertEquals(COMPLETED.name(), StorageService.instance.getBootstrapState());

                String operationMode = StorageService.instance.getOperationMode();
                assertEquals(DECOMMISSION_FAILED.name(), operationMode);

                // try to decommission again, now successfully

                try
                {
                    StorageService.instance.decommission(true);

                    // decommission was successful, so we reset failed decommission mode
                    assertFalse(StorageService.instance.isDecommissionFailed());

                    assertEquals(DECOMMISSIONED.name(), StorageService.instance.getBootstrapState());
                    assertFalse(StorageService.instance.isDecommissioning());
                }
                catch (Throwable t)
                {
                    fail("the second decommission attempt should pass but it failed on: " + t.getMessage());
                }

                // check that decommissioning of already decommissioned node has no effect

                try
                {
                    assertEquals(DECOMMISSIONED.name(), StorageService.instance.getBootstrapState());
                    assertFalse(StorageService.instance.isDecommissionFailed());

                    StorageService.instance.decommission(true);

                    assertEquals(DECOMMISSIONED.name(), StorageService.instance.getBootstrapState());
                    assertFalse(StorageService.instance.isDecommissionFailed());
                    assertFalse(StorageService.instance.isDecommissioning());
                }
                catch (Throwable t)
                {
                    fail("Decommissioning already decommissioned node should be no-op operation.");
                }
            });
        }
    }

    @Test
    public void testDecommissionAfterNodeRestart() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP)
                                                                       .with(NETWORK))
                                           .withInstanceInitializer((classLoader, threadGroup, num, generation) -> {
                                               // we do not want to install BB after restart of a node which
                                               // failed to decommission which is the second generation, here
                                               // as "1" as it is counted from 0.
                                               if (num == 1 && generation != 1)
                                                   BB.install(classLoader, num);
                                           })
                                           .start()))
        {
            IInvokableInstance instance = cluster.get(1);

            instance.runOnInstance(() -> {
                assertEquals(COMPLETED.name(), StorageService.instance.getBootstrapState());

                // pretend that decommissioning has failed in the middle

                try
                {
                    StorageService.instance.decommission(true);
                    fail("the first attempt to decommission should fail");
                }
                catch (Throwable t)
                {
                    assertEquals("simulated error in prepareUnbootstrapStreaming", t.getMessage());
                }

                // node is in DECOMMISSION_FAILED mode
                String operationMode = StorageService.instance.getOperationMode();
                assertEquals(DECOMMISSION_FAILED.name(), operationMode);
            });

            // restart the node which we failed to decommission
            stopUnchecked(instance);
            instance.startup();

            // it is back to normal so let's decommission again

            String oprationMode = instance.callOnInstance(() -> StorageService.instance.getOperationMode());
            assertEquals(NORMAL.name(), oprationMode);

            instance.runOnInstance(() -> {
                try
                {
                    StorageService.instance.decommission(true);
                }
                catch (InterruptedException e)
                {
                    fail("Should decommission the node");
                }

                assertEquals(DECOMMISSIONED.name(), StorageService.instance.getBootstrapState());
                assertFalse(StorageService.instance.isDecommissionFailed());
                assertFalse(StorageService.instance.isDecommissioning());
            });
        }
    }


    @Test
    public void testAbortingDecommissionRestreams() throws Exception
    {
        // https://issues.apache.org/jira/browse/CASSANDRA-16290
        // We demonstrate here that decommissioning and then aborting decommission is unsafe
        // if we've persisted transferred ranges and then skip them for something which was delivered after we aborted the decommission but before we resumed
        try (Cluster cluster = builder().withNodes(4)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                    // disable hints to simplify test
                                                                    .set("hinted_handoff_enabled", false)
                                        )
                                        // only install on the first generation of node2: a restarted instance gets a
                                        // fresh classloader, so any static "already failed once" state would be reset
                                        // and the resumed decommission would fail again
                                        .withInstanceInitializer((cl, threadGroup, num, generation) -> {
                                            if (num == 2 && generation == 0)
                                                BB.streamHintsInstall(cl);
                                        })
                                        .start())
        {
            // We need blob columns here so later we can do Murmur3Partitioner.LongToken.keyForToken(token);
            populate(cluster, 0, 100, 1, 2, ConsistencyLevel.QUORUM, "pk blob, ck blob, v blob");

            IInvokableInstance leavingNode = cluster.get(2);

            leavingNode.nodetoolResult("decommission").asserts().failure();
            leavingNode.runOnInstance(() -> assertEquals(DECOMMISSION_FAILED, StorageService.Mode.valueOf(StorageService.instance.getOperationMode())));

            // abort the decommission
            ClusterUtils.stopUnchecked(leavingNode);
            ClusterUtils.start(leavingNode, props -> {});
            ClusterUtils.awaitRingHealthy(leavingNode);

            // Stop the non leaving nodes so we can write at ONE and fail to stream that datum
            ClusterUtils.stopUnchecked(cluster.get(1));
            ClusterUtils.stopUnchecked(cluster.get(3));
            ClusterUtils.stopUnchecked(cluster.get(4));

            List<Murmur3Partitioner.LongToken> tokens = ClusterUtils.getLocalTokens(leavingNode).stream().map(t -> new Murmur3Partitioner.LongToken(Long.parseLong(t))).collect(Collectors.toList());
            for (Murmur3Partitioner.LongToken token : tokens)
            {
                ByteBuffer key = Murmur3Partitioner.LongToken.keyForToken(token);
                leavingNode.coordinator().execute("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v) VALUES (?, ?, ?)", ConsistencyLevel.ONE, key, key, key);
            }

            ClusterUtils.start(cluster.get(1), props -> {});
            ClusterUtils.start(cluster.get(3), props -> {});
            ClusterUtils.start(cluster.get(4), props -> {});

            ClusterUtils.awaitRingHealthy(leavingNode);

            Object[][] ranges = leavingNode.executeInternal("SELECT keyspace_name from system." + TRANSFERRED_RANGES_V2);

            assertTrue("transferred ranges missing entirely", ranges.length > 0);
            assertTrue("transferred ranges present for keyspace", Arrays.stream(ranges).anyMatch(x -> x[0].equals(KEYSPACE)));

            // Resume decomm
            leavingNode.nodetoolResult("decommission").asserts().success();

            // Try and read data we wrote at ONE at ALL
            for (Murmur3Partitioner.LongToken token : tokens)
            {
                ByteBuffer key = Murmur3Partitioner.LongToken.keyForToken(token);
                Object[][] resp = cluster.get(1).coordinator().execute("SELECT pk from " + KEYSPACE + ".tbl where pk=?", ConsistencyLevel.ALL, key);
                assertTrue("We should get a response for this key we wrote it at ONE", resp.length > 0);
                assertEquals(key, resp[0][0]);
            }
        }
    }

    @Test
    public void testDecommissionFailsWhileBatchesAreKept() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP)
                                                                       .with(NETWORK))
                                           .start()))
        {
            cluster.get(1).runOnInstance(() -> {
                // a batch at a messaging version above the highest this node knows is kept, not replayed
                TimeUUID id = TimeUUID.Generator.atUnixMillis(currentTimeMillis() - DAYS.toMillis(1), 0);
                executeInternal("INSERT INTO system.batches (id, mutations, version) VALUES (?, ?, ?)",
                                id, List.of(ByteBuffer.wrap(new byte[]{ 1 })), MessagingService.maximum_version + 1);

                // the decommission fails before the node starts leaving the ring, with no replay before it
                try
                {
                    StorageService.instance.decommission(true);
                    fail("the decommission should fail while the batch is kept");
                }
                catch (Throwable t)
                {
                    assertTrue(t.getMessage(), t.getMessage().contains(id.toString()));
                }
                assertFalse(StorageService.instance.getTokenMetadata().isLeaving(getBroadcastAddressAndPort()));
                assertEquals(NORMAL.name(), StorageService.instance.getOperationMode());
                assertEquals(COMPLETED.name(), StorageService.instance.getBootstrapState());

                // once the row is deleted, the decommission completes
                executeInternal("DELETE FROM system.batches WHERE id = ?", id);
                try
                {
                    StorageService.instance.decommission(true);
                }
                catch (InterruptedException e)
                {
                    throw new RuntimeException(e);
                }
                assertEquals(DECOMMISSIONED.name(), StorageService.instance.getBootstrapState());
            });
        }
    }

    @Test
    public void testDecommissionFailsAtUndecodableBatch() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP)
                                                                       .with(NETWORK))
                                           .start()))
        {
            // the batchlog replay task of node 1 also reports its failure as uncaught
            cluster.setUncaughtExceptionsFilter((node, t) -> node == 1 && t.getMessage() != null &&
                                                             t.getMessage().contains("cannot be decoded"));
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int PRIMARY KEY, v int)");
            cluster.get(1).runOnInstance(() -> {
                // a batch naming a column this node does not have cannot be decoded
                TableMetadata withAdded = Schema.instance.getTableMetadata(KEYSPACE, "tbl")
                                                         .unbuild()
                                                         .addRegularColumn("added", Int32Type.instance)
                                                         .build();
                DecoratedKey key = withAdded.partitioner.decorateKey(ByteBufferUtil.bytes(0));
                Mutation.SimpleBuilder mutation = Mutation.simpleBuilder(KEYSPACE, key);
                mutation.update(withAdded).row().add("added", 1);
                // old enough to be replayed without relying on the decommission sleeping past the batchlog timeout
                long millis = currentTimeMillis() - BatchlogManager.getBatchlogTimeout();
                TimeUUID id = TimeUUID.Generator.atUnixMillis(millis, 0);
                BatchlogManager.store(Batch.createLocal(id, FBUtilities.timestampMicros(), List.of(mutation.build())));

                // the decommission fails at the batchlog replay, with the decoding error of the batch
                try
                {
                    StorageService.instance.decommission(true);
                    fail("the decommission should fail at the batch");
                }
                catch (Throwable t)
                {
                    assertTrue(t.getMessage(), t.getMessage().contains(id.toString()));
                    assertTrue(t.getMessage(), t.getMessage().contains("Unknown column added"));
                }
                assertEquals(DECOMMISSION_FAILED.name(), StorageService.instance.getOperationMode());
                // the batch is kept
                assertFalse(executeInternal("SELECT id FROM system.batches WHERE id = ?", id).isEmpty());

                // once the row is deleted, the decommission completes
                executeInternal("DELETE FROM system.batches WHERE id = ?", id);
                try
                {
                    StorageService.instance.decommission(true);
                }
                catch (InterruptedException e)
                {
                    throw new RuntimeException(e);
                }
                assertEquals(DECOMMISSIONED.name(), StorageService.instance.getBootstrapState());
            });
        }
    }

    public static class BB
    {
        private static int invocations = 0;

        public static void install(ClassLoader classLoader, Integer num)
        {
            new ByteBuddy().rebase(StorageService.class)
                           .method(named("prepareUnbootstrapStreaming"))
                           .intercept(MethodDelegation.to(DecommissionTest.BB.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        static void streamHintsInstall(ClassLoader cl)
        {
            new ByteBuddy().rebase(StorageService.class)
                           .method(named("streamHints"))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }


        @SuppressWarnings("unused")
        public static Supplier<Future<StreamState>> prepareUnbootstrapStreaming(@SuperCall Callable<Supplier<Future<StreamState>>> zuper)
        {
            ++invocations;

            if (invocations == 1)
                throw new RuntimeException("simulated error in prepareUnbootstrapStreaming");

            try
            {
                return zuper.call();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        }

        @SuppressWarnings("unused")
        public static Future<?> streamHints(@SuperCall Callable<Future<?>> zuper)
        {
            // this is only installed on the first startup of the leaving node, so every invocation
            // here belongs to the decommission attempt we want to fail at the last possible moment
            return ImmediateFuture.failure(new IOException("failing hints so that decomm fails at last moment possible"));
        }
    }
}
