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

package org.apache.cassandra.tracing;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Queue;

import javax.annotation.Nonnull;

import com.google.common.collect.ImmutableList;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Attributes;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.UseStatement;
import org.apache.cassandra.utils.redaction.Redactable;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.TracingClientState;
import org.apache.cassandra.utils.progress.ProgressEvent;
import org.apache.cassandra.utils.redaction.Redaction;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

public final class TracingTest extends CQLTester
{
    @BeforeClass
    public static void setupDD()
    {
        prepareServer();
        requireNetwork();
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void test()
    {
        List<String> traces = new ArrayList<>();
        Tracing tracing = new TracingTestImpl(traces);
        tracing.newSession(ClientState.forInternalCalls(), Tracing.TraceType.NONE);
        TraceState state = tracing.begin("test-request", Collections.<String,String>emptyMap());
        state.trace("test-1");
        state.trace("test-2");
        state.trace("test-3");
        tracing.stopSession();

        assert null == tracing.get();
        assert 4 == traces.size();
        assert "test-request".equals(traces.get(0));
        assert "test-1".equals(traces.get(1));
        assert "test-2".equals(traces.get(2));
        assert "test-3".equals(traces.get(3));
    }

    @Test
    public void test_get()
    {
        List<String> traces = new ArrayList<>();
        Tracing tracing = new TracingTestImpl(traces);
        tracing.newSession(ClientState.forInternalCalls(), Tracing.TraceType.NONE);
        tracing.begin("test-request", Collections.<String,String>emptyMap());
        tracing.get().trace("test-1");
        tracing.get().trace("test-2");
        tracing.get().trace("test-3");
        tracing.stopSession();

        assert null == tracing.get();
        assert 4 == traces.size();
        assert "test-request".equals(traces.get(0));
        assert "test-1".equals(traces.get(1));
        assert "test-2".equals(traces.get(2));
        assert "test-3".equals(traces.get(3));
    }

    @Test
    public void test_get_uuid()
    {
        List<String> traces = new ArrayList<>();
        Tracing tracing = new TracingTestImpl(traces);
        TimeUUID uuid = tracing.newSession(ClientState.forInternalCalls(), Tracing.TraceType.NONE);
        tracing.begin("test-request", Collections.<String,String>emptyMap());
        tracing.get(uuid).trace("test-1");
        tracing.get(uuid).trace("test-2");
        tracing.get(uuid).trace("test-3");
        tracing.stopSession();

        assert null == tracing.get();
        assert 4 == traces.size();
        assert "test-request".equals(traces.get(0));
        assert "test-1".equals(traces.get(1));
        assert "test-2".equals(traces.get(2));
        assert "test-3".equals(traces.get(3));
    }

    @Test
    public void test_customPayload()
    {
        List<String> traces = new ArrayList<>();
        ByteBuffer customPayloadValue = ByteBuffer.wrap("test-value".getBytes());

        Map<String,ByteBuffer> customPayload = Collections.singletonMap("test-key", customPayloadValue);

        TracingTestImpl tracing = new TracingTestImpl(traces);
        tracing.newSession(ClientState.forInternalCalls(), customPayload);
        TraceState state = tracing.begin("test-custom_payload", Collections.<String,String>emptyMap());
        state.trace("test-1");
        state.trace("test-2");
        state.trace("test-3");
        tracing.stopSession();

        assert null == tracing.get();
        assert 4 == traces.size();
        assert "test-custom_payload".equals(traces.get(0));
        assert "test-1".equals(traces.get(1));
        assert "test-2".equals(traces.get(2));
        assert "test-3".equals(traces.get(3));
        assert tracing.getPayloads().containsKey("test-key");
        assert customPayloadValue.equals(tracing.getPayloads().get("test-key"));
    }

    @Test
    public void testTraceSensitive()
    {
        List<String> sensitiveTraces = new ArrayList<>();
        List<String> redactedTraces = new ArrayList<>();
        List<String> notifications = new ArrayList<>();

        TraceState state = sensitiveTraceState(sensitiveTraces, redactedTraces);
        state.enableActivityNotification("test-tag");
        state.addProgressListener((tag, pe) -> notifications.add(pe.getMessage()));

        // the client receives the message with the sensitive data, and the redacted one is only offered to the logs
        state.traceSensitive("test-sensitive", "test-redacted");
        assertThat(sensitiveTraces).containsExactly("test-sensitive");
        assertThat(redactedTraces).containsExactly("test-redacted");
        assertThat(notifications).containsExactly("test-sensitive");

        // regular traces use the same message for both
        state.trace("test-plain");
        assertThat(sensitiveTraces).containsExactly("test-sensitive", "test-plain");
        assertThat(redactedTraces).containsExactly("test-redacted", "test-plain");
        assertThat(notifications).containsExactly("test-sensitive", "test-plain");

        assertThat(state.waitActivity(1)).isEqualTo(TraceState.Status.ACTIVE);
    }

    @Test
    public void testTraceRedactableArguments()
    {
        List<String> sensitiveTraces = new ArrayList<>();
        List<String> redactedTraces = new ArrayList<>();
        List<Redaction> requested = new ArrayList<>();
        Redactable arg = redaction -> {
            requested.add(redaction);
            return redaction.shouldRedact() ? "redacted" : "secret";
        };

        // without a tracing session the argument is not even converted to strings
        assertThat(Tracing.isTracing()).isFalse();
        Tracing.trace("test-arg: {}", arg);
        Tracing.trace("test-lambda: {}", redaction -> { requested.add(redaction); return "x"; });
        Tracing.trace("test-args: {} {}", arg, "plain");
        Tracing.trace("test-args: {} {} {}", arg, "plain", 1);
        Tracing.trace("test-args: {} {} {} {}", arg, "plain", 1, 2);
        Tracing.trace(arg);
        Tracing.trace(redaction -> { requested.add(redaction); return "x"; });
        assertThat(requested).isEmpty();

        // with a tracing session the client gets the sensitive string and the logs get the redacted one
        Tracing.instance.set(sensitiveTraceState(sensitiveTraces, redactedTraces));
        try
        {
            Tracing.trace("test-arg: {}", arg);
            Tracing.trace("test-args: {} {}", "plain", arg);
            Tracing.trace("test-args: {} {} {}", arg, "plain", 1);
            Tracing.trace("test-args: {} {} {} {}", arg, "plain", 1, 2);
            Tracing.trace("test-plain: {}", "plain");
            Tracing.trace("test-plain-multi: {} {} {} {}", "a", "b", "c", "d");
            // a null argument is traced as such, independently of its static type
            Redactable nullRedactable = null;
            Tracing.trace("test-null: {}", nullRedactable);
            Tracing.trace("test-null: {}", (Object) nullRedactable);
            // lambdas and method references can be passed without a cast
            Tracing.trace("test-lambda: {}", redaction -> redaction.shouldRedact() ? "redacted" : "secret");
            // the whole message can also be redactable
            Tracing.trace(redaction -> redaction.shouldRedact() ? "test-message: redacted" : "test-message: secret");
            Tracing.trace((Redactable) null);
        }
        finally
        {
            Tracing.instance.set(null);
        }
        assertThat(requested).containsExactly(Redaction.NONE, Redaction.REDACT,
                                              Redaction.NONE, Redaction.REDACT,
                                              Redaction.NONE, Redaction.REDACT,
                                              Redaction.NONE, Redaction.REDACT);
        assertThat(sensitiveTraces).containsExactly("test-arg: secret",
                                                    "test-args: plain secret",
                                                    "test-args: secret plain 1",
                                                    "test-args: secret plain 1 2",
                                                    "test-plain: plain",
                                                    "test-plain-multi: a b c d",
                                                    "test-null: null",
                                                    "test-null: null",
                                                    "test-lambda: secret",
                                                    "test-message: secret",
                                                    "null");
        assertThat(redactedTraces).containsExactly("test-arg: redacted",
                                                   "test-args: plain redacted",
                                                   "test-args: redacted plain 1",
                                                   "test-args: redacted plain 1 2",
                                                   "test-plain: plain",
                                                   "test-plain-multi: a b c d",
                                                   "test-null: null",
                                                   "test-null: null",
                                                   "test-lambda: redacted",
                                                   "test-message: redacted",
                                                   "null");
    }

    private static @Nonnull TraceState sensitiveTraceState(List<String> sensitiveTraces, List<String> redactedTraces)
    {
        return new TraceState(ClientState.forInternalCalls(),
                              InetAddressAndPort.getLoopbackAddress(),
                              nextTimeUUID(),
                              Tracing.TraceType.REPAIR)
        {
            @Override
            protected void traceImpl(String message)
            {
                sensitiveTraces.add(message);
            }

            @Override
            protected void traceImpl(String sensitiveMessage, String redactedMessage)
            {
                redactedTraces.add(redactedMessage);
                super.traceImpl(sensitiveMessage, redactedMessage);
            }
        };
    }

    @Test
    public void test_states()
    {
        List<String> traces = new ArrayList<>();
        Tracing tracing = new TracingTestImpl(traces);
        tracing.newSession(ClientState.forInternalCalls(), Tracing.TraceType.REPAIR);
        tracing.begin("test-request", Collections.<String,String>emptyMap());
        tracing.get().enableActivityNotification("test-tag");
        assert TraceState.Status.IDLE == tracing.get().waitActivity(1);
        tracing.get().trace("test-1");
        assert TraceState.Status.ACTIVE == tracing.get().waitActivity(1);
        tracing.get().stop();
        assert TraceState.Status.STOPPED == tracing.get().waitActivity(1);
        tracing.stopSession();
        assert null == tracing.get();
    }

    @Test
    public void test_progress_listener()
    {
        List<String> traces = new ArrayList<>();
        Tracing tracing = new TracingTestImpl(traces);
        tracing.newSession(ClientState.forInternalCalls(), Tracing.TraceType.REPAIR);
        tracing.begin("test-request", Collections.<String,String>emptyMap());
        tracing.get().enableActivityNotification("test-tag");

        tracing.get().addProgressListener((String tag, ProgressEvent pe) -> {
            assert "test-tag".equals(tag);
            assert "test-trace".equals(pe.getMessage());
        });

        tracing.get().trace("test-trace");
        tracing.stopSession();
        assert null == tracing.get();
    }

    @Test
    public void test_adding_keyspace_to_trace_state()
    {
        Tracing tracing = Tracing.instance;
        String keyspace = "someKeyspace";
        TimeUUID sessionId = tracing.newSession(TracingClientState.withTracedKeyspace(keyspace), Tracing.TraceType.QUERY);

        assert keyspace.equals(((TracingClientState)tracing.get().clientState).tracedKeyspace());
        assert keyspace.equals(((TracingClientState)tracing.get(sessionId).clientState).tracedKeyspace());
        assert keyspace.equals(tracing.get().tracedKeyspace());

        Map<ParamType, Object> headers = tracing.addTraceHeaders(new HashMap<>());
        assert keyspace.equals(headers.get(ParamType.TRACE_KEYSPACE));
        tracing.stopSession();
    }

    @Test
    public void test_cloning_tracing_state()
    {
        String keyspace = "someKeyspace";
        String otherKeyspace = "otherKeyspace";
        TracingClientState state = TracingClientState.withTracedKeyspace(keyspace);

        ClientState clientState = state.cloneWithKeyspaceIfSet(otherKeyspace);
        assert clientState instanceof TracingClientState;
        assert keyspace.equals(((TracingClientState)clientState).tracedKeyspace());
    }

    @Test
    public void test_initializing_from_message_with_keyspace()
    {
        ClientStateAccumulatingTracing tracing = new ClientStateAccumulatingTracing();

        Message<Object> message = Message.builder(Verb._TEST_1, new Object())
                                         .withParam(ParamType.TRACE_KEYSPACE, "testKeyspace")
                                         .withParam(ParamType.TRACE_SESSION, nextTimeUUID())
                                         .build();

        TraceState traceState = tracing.initializeFromMessage(message.header);

        assert traceState.clientState instanceof TracingClientState;
        assert "testKeyspace".equals(((TracingClientState) traceState.clientState).tracedKeyspace());
    }

    @Test
    public void test_initializing_from_message_without_keyspace()
    {
        ClientStateAccumulatingTracing tracing = new ClientStateAccumulatingTracing();

        Message<Object> message = Message.builder(Verb._TEST_1, new Object())
                                         .withParam(ParamType.TRACE_SESSION, nextTimeUUID())
                                         .build();

        TraceState traceState = tracing.initializeFromMessage(message.header);

        assert traceState.clientState instanceof TracingClientState;
        assert ((TracingClientState) traceState.clientState).tracedKeyspace() == null;
    }

    @Test
    public void test_tracing_outgoing_message_with_keyspace()
    {
        ClientStateAccumulatingTracing tracing = new ClientStateAccumulatingTracing();

        Message<Object> message = Message.builder(Verb._TEST_1, new Object())
                                         .withParam(ParamType.TRACE_KEYSPACE, "testKeyspace")
                                         .withParam(ParamType.TRACE_SESSION, nextTimeUUID())
                                         .build();

        tracing.traceOutgoingMessage(message, 999, InetAddressAndPort.getLocalHost());

        assert tracing.states.size() == 1;
        assert tracing.states.peek() instanceof TracingClientState;
        assert "testKeyspace".equals(((TracingClientState) tracing.states.peek()).tracedKeyspace());
    }

    @Test
    public void test_tracing_outgoing_message_without_keyspace()
    {
        ClientStateAccumulatingTracing tracing = new ClientStateAccumulatingTracing();

        Message<Object> message = Message.builder(Verb._TEST_1, new Object())
                                         .withParam(ParamType.TRACE_SESSION, nextTimeUUID())
                                         .build();

        tracing.traceOutgoingMessage(message, 999, InetAddressAndPort.getLocalHost());

        assert tracing.states.size() == 1;
        assert tracing.states.peek() instanceof TracingClientState;
        assert ((TracingClientState) tracing.states.peek()).tracedKeyspace() == null;
    }

    @Test
    public void test_tracing_setting_traced_keyspace()
    {
        Tracing tracing = Tracing.instance;
        ClientState cs = ClientState.forInternalCalls();
        tracing.newSession(cs, Tracing.TraceType.QUERY);

        String keyspace = "keyspace1";
        UseStatement stmt = new UseStatement(keyspace);
        Tracing.setupTracedKeyspace(stmt);
        assert keyspace.equals(tracing.get().tracedKeyspace());

        String batchKeyspace = createKeyspace("CREATE KEYSPACE %s WITH replication={ 'class' : 'SimpleStrategy', 'replication_factor' : 1 }");
        String tbl = createTable(batchKeyspace, "CREATE TABLE %s (id int primary key, val int)");
        List<String> queries = ImmutableList.of(
            format("INSERT INTO %s.%s (id, val) VALUES (0, 0) USING TTL %d;", batchKeyspace, tbl, 1),
            format("INSERT INTO %s.%s (id, val) VALUES (1, 1) USING TTL %d;", batchKeyspace, tbl, 1)
        );

        List<ModificationStatement> statements = new ArrayList<>(queries.size());
        for (String query : queries)
            statements.add((ModificationStatement) QueryProcessor.parseStatement(query, cs));

        BatchStatement batchStmt = new BatchStatement(null, BatchStatement.Type.UNLOGGED, VariableSpecifications.empty(), statements, Attributes.none());
        Tracing.setupTracedKeyspace(batchStmt);
        assert batchKeyspace.equals(tracing.get().tracedKeyspace());
        tracing.stopSession();
    }

    private static final class ClientStateAccumulatingTracing extends Tracing
    {
        Queue<ClientState> states = new LinkedList<>();

        @Override
        protected void stopSessionImpl()
        {}

        @Override
        public TraceState begin(String request, InetAddress client, Map<String, String> parameters)
        {
            return null;
        }

        @Override
        protected TraceState newTraceState(ClientState state, InetAddressAndPort coordinator, TimeUUID sessionId, TraceType traceType)
        {
            return new TraceStateImpl(state, coordinator, sessionId, traceType);
        }

        @Override
        public void trace(ClientState clientState, ByteBuffer sessionId, String message, int ttl)
        {
            states.add(clientState);
        }
    }
}
