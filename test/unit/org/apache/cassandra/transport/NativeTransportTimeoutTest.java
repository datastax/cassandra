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

package org.apache.cassandra.transport;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.utils.MonotonicClock;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;

import com.codahale.metrics.Meter;
import com.codahale.metrics.Timer;
import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSetFuture;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.OverloadedException;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.transport.messages.StartupMessage;
import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

@RunWith(BMUnitRunner.class)
public class NativeTransportTimeoutTest extends CQLTester
{
    static Semaphore EXECUTE_BARRIER;
    static Semaphore WAIT_BARRIER;
    static volatile boolean TIME_OUT_STARTUP;

    @Test
    @BMRules(rules = { @BMRule(name = "Delay request processing on NTR stage",
                       targetClass = "org.apache.cassandra.transport.Dispatcher$RequestProcessor",
                       targetMethod = "run",
                       targetLocation = "AT ENTRY",
                       condition = "$0.request.getCustomPayload() != null",
                       action = "org.apache.cassandra.transport.NativeTransportTimeoutTest.WAIT_BARRIER.release(); " +
                                "org.apache.cassandra.transport.NativeTransportTimeoutTest.EXECUTE_BARRIER.acquire(); " +
                                "flag(Thread.currentThread());"),
                       @BMRule(name = "Mock NTR timeout from Dispatcher.processRequest",
                       targetClass = "org.apache.cassandra.config.DatabaseDescriptor",
                       targetMethod = "getNativeTransportTimeout",
                       targetLocation = "AT ENTRY",
                       condition = "flagged(Thread.currentThread()) && callerEquals(\"Dispatcher.processRequest\", true)",
                       action = "clear(Thread.currentThread()); " +
                                "return 10000000;") })
    public void testNativeTransportLoadShedding() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        Statement statement = new SimpleStatement("SELECT * FROM " + KEYSPACE + '.' + currentTable());
        doTestLoadShedding(false, statement);
    }

    @Test
    @BMRules(rules = { @BMRule(name = "Delay elapsedTimeSinceCreationCheck from async stage",
                       targetClass = "org.apache.cassandra.transport.Message$Request",
                       targetMethod = "elapsedTimeSinceCreation",
                       targetLocation = "AT ENTRY",
                       condition = "$this.getCustomPayload() != null && !callerEquals(\"Message$Request.execute\", true)",
                       action = "org.apache.cassandra.transport.NativeTransportTimeoutTest.WAIT_BARRIER.release(); " +
                                "org.apache.cassandra.transport.NativeTransportTimeoutTest.EXECUTE_BARRIER.acquire(); " +
                                "flag(Thread.currentThread());"),
                       @BMRule(name = "Mock native transport timeout from async stage",
                       targetClass = "org.apache.cassandra.config.DatabaseDescriptor",
                       targetMethod = "getNativeTransportTimeout",
                       targetLocation = "AT ENTRY",
                       condition = "flagged(Thread.currentThread()) && callerMatches(\".*maybeExecuteAsync.*\", true)",
                       action = "clear(Thread.currentThread()); " +
                                "return 10000000;") })
    public void testAsyncStageLoadShedding() throws Throwable
    {
        CassandraRelevantProperties.NATIVE_TRANSPORT_ASYNC_READ_WRITE_ENABLED.setBoolean(true);

        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");

            Statement statement = new SimpleStatement("SELECT * FROM " + KEYSPACE + '.' + currentTable());
            doTestLoadShedding(true, statement);

            Statement insert1 = new SimpleStatement("INSERT INTO " + KEYSPACE + '.' + currentTable() + " (pk, v) VALUES (1, 'foo')");
            Statement insert2 = new SimpleStatement("INSERT INTO " + KEYSPACE + '.' + currentTable() + " (pk, v) VALUES (2, 'bar')");
            statement = new BatchStatement().add(insert1).add(insert2);
            doTestLoadShedding(true, statement);

            PreparedStatement ps = sessionNet().prepare("SELECT * FROM " + KEYSPACE + '.' + currentTable());
            doTestLoadShedding(true, ps.bind());
        }
        finally
        {
            CassandraRelevantProperties.NATIVE_TRANSPORT_ASYNC_READ_WRITE_ENABLED.setBoolean(false);
        }
    }

    @Test
    @BMRule(name = "Time out STARTUP before it starts",
            targetClass = "org.apache.cassandra.transport.Message$Request",
            targetMethod = "elapsedTimeSinceCreation",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.transport.NativeTransportTimeoutTest.TIME_OUT_STARTUP && " +
                        "$this.type == org.apache.cassandra.transport.Message$Type.STARTUP",
            action = "return org.apache.cassandra.config.DatabaseDescriptor.getNativeTransportTimeout($1) + 1;")
    public void testV5StartupTimedOutBeforeProcessing() throws Throwable
    {
        requireNetwork();
        // no other client connects from this address
        InetAddress peer = InetAddress.getByName("127.0.0.2");
        ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(peer);
        Map<String, String> options = new HashMap<>();
        options.put(StartupMessage.CQL_VERSION, QueryProcessor.CQL_VERSION.toString());
        try
        {
            try (Socket socket = new Socket(nativeAddr, nativePort, peer, 0))
            {
                socket.setSoTimeout((int) TimeUnit.SECONDS.toMillis(10));
                DataInputStream in = new DataInputStream(socket.getInputStream());

                TIME_OUT_STARTUP = true;
                // no V5 pipeline can be configured with this compression
                options.put(StartupMessage.COMPRESSION, "unknown");
                socket.getOutputStream().write(CQLConnectionTest.startupV5(options));
                Assert.assertEquals(Message.Type.ERROR.opcode, readResponseOpcode(in));
                options.remove(StartupMessage.COMPRESSION);
                socket.getOutputStream().write(CQLConnectionTest.startupV5(options));
                Assert.assertEquals(Message.Type.ERROR.opcode, readResponseOpcode(in));
                TIME_OUT_STARTUP = false;

                // the connection still expects an unframed STARTUP
                socket.getOutputStream().write(CQLConnectionTest.startupV5(options));
                Assert.assertEquals(Message.Type.READY.opcode, readResponseOpcode(in));
            }
            Awaitility.await()
                      .atMost(10, TimeUnit.SECONDS)
                      .untilAsserted(() -> Assert.assertEquals(0, allocator.endpointUsing()));
        }
        finally
        {
            TIME_OUT_STARTUP = false;
            // releasing the last reference removes the allocator, so a later lookup creates a new one
            allocator.release();
        }
        Awaitility.await()
                  .atMost(10, TimeUnit.SECONDS)
                  .untilAsserted(() -> {
                      ClientResourceLimits.Allocator next = ClientResourceLimits.getAllocatorForEndpoint(peer);
                      next.release();
                      Assert.assertNotSame(allocator, next);
                  });
    }

    private static int readResponseOpcode(DataInputStream in) throws IOException
    {
        byte[] header = new byte[Envelope.Header.LENGTH];
        in.readFully(header);
        // an unframed V5 response
        Assert.assertEquals((byte) Message.Direction.RESPONSE.addToVersion(ProtocolVersion.V5.asInt()), header[0]);
        in.readFully(new byte[ByteBuffer.wrap(header).getInt(5)]);
        return header[4];
    }

    private void doTestLoadShedding(boolean useAsyncStages, Statement statement) throws InterruptedException
    {
        EXECUTE_BARRIER = new Semaphore(0);
        WAIT_BARRIER = new Semaphore(0);

        Meter timedOutMeter;
        Timer queueTimer;

        Session session = sessionNet();

        // custom payload used to make detection of this statement easy early in byteman rules
        statement.setOutgoingPayload(Collections.singletonMap("sentinel", ByteBuffer.wrap(new byte[0])));

        if (useAsyncStages)
        {
            timedOutMeter = ClientMetrics.instance.timedOutBeforeAsyncProcessing;
            queueTimer = ClientMetrics.instance.asyncQueueTime;
        }
        else
        {
            timedOutMeter = ClientMetrics.instance.timedOutBeforeProcessing;
            queueTimer = ClientMetrics.instance.queueTime;
        }

        long initialTimedOut = timedOutMeter.getCount();

        ResultSetFuture rsf = session.executeAsync(statement);

        // once WAIT_BARRIER is acquired, the Stage we want an OverloadedException from is executing the statement,
        // but it hasn't yet retrieved the elapsed time. It will not proceed until the EXECUTE_BARRIER is released.
        // The Byteman rules in the tests will override the native transport timeout to 10 milliseconds from that
        // callsite. Therefore, to ensure an OverloadedException by exceeding the timeout, we need to sleep for 10
        // milliseconds plus 2x the error of approxTime (creation timestamp error + error when getting current time).
        WAIT_BARRIER.acquire();
        Thread.sleep(10 + TimeUnit.MILLISECONDS.convert(MonotonicClock.Global.approxTime.error(), TimeUnit.NANOSECONDS) * 2);
        EXECUTE_BARRIER.release();

        Assertions.assertThatThrownBy(rsf::get).hasCauseInstanceOf(OverloadedException.class);
        Assert.assertEquals(initialTimedOut + 1, timedOutMeter.getCount());
        double queueTimer_in_micros = queueTimer.getSnapshot().get999thPercentile();
        long queuetimer_in_nanos = TimeUnit.NANOSECONDS.convert((long) queueTimer_in_micros, TimeUnit.MICROSECONDS);
        Assert.assertTrue(queuetimer_in_nanos > TimeUnit.NANOSECONDS.convert(10, TimeUnit.MILLISECONDS));
    }
}
