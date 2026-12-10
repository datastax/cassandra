/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.cassandra.tracing;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.TracingClientState;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.redaction.Redactable;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_TRACING_CLASS;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;

/**
 * A trace session context. Able to track and store trace sessions. A session is usually a user initiated query, and may
 * have multiple local and remote events before it is completed.
 */
public abstract class Tracing extends ExecutorLocals.Impl
{
    public static final IVersionedSerializer<TraceType> traceTypeSerializer = new IVersionedSerializer<TraceType>()
    {
        public void serialize(TraceType traceType, DataOutputPlus out, int version) throws IOException
        {
            out.write((byte)traceType.ordinal());
        }

        public TraceType deserialize(DataInputPlus in, int version) throws IOException
        {
            return TraceType.deserialize(in.readByte());
        }

        public long serializedSize(TraceType traceType, int version)
        {
            return 1;
        }
    };

    public static void logAndTrace(Logger logger, String message, Object... args)
    {
        logger.trace(message, args);
        trace(message, args);
    }

    /* this enum is used in serialization; preserve order for compatibility */
    public enum TraceType
    {
        NONE,
        QUERY,
        REPAIR;

        private static final TraceType[] ALL_VALUES = values();

        public static TraceType deserialize(byte b)
        {
            if (b < 0 || ALL_VALUES.length <= b)
                return NONE;
            return ALL_VALUES[b];
        }

        public static byte serialize(TraceType value)
        {
            return (byte) value.ordinal();
        }

        private static final int[] TTLS = { DatabaseDescriptor.getTracetypeQueryTTL(),
                                            DatabaseDescriptor.getTracetypeQueryTTL(),
                                            DatabaseDescriptor.getTracetypeRepairTTL() };

        public int getTTL()
        {
            return TTLS[ordinal()];
        }
    }

    protected static final Logger logger = LoggerFactory.getLogger(Tracing.class);

    protected final ConcurrentMap<TimeUUID, TraceState> sessions = new ConcurrentHashMap<>();

    public static final Tracing instance;

    static
    {
        Tracing tracing = null;
        String customTracingClass = CUSTOM_TRACING_CLASS.getString();
        if (null != customTracingClass)
        {
            try
            {
                tracing = FBUtilities.construct(customTracingClass, "Tracing");
                logger.info("Using the {} class to trace queries (as requested by the {} system property)",
                            customTracingClass, CUSTOM_TRACING_CLASS.getKey());
            }
            catch (Exception e)
            {
                JVMStabilityInspector.inspectThrowable(e);
                logger.error(String.format("Cannot use class %s for tracing, ignoring by defaulting to normal tracing", customTracingClass), e);
            }
        }
        instance = tracing == null ? new TracingImpl() : tracing;
    }

    public TimeUUID getSessionId()
    {
        assert isTracing();
        return get().sessionId;
    }

    public TraceType getTraceType()
    {
        assert isTracing();
        return get().traceType;
    }

    public int getTTL()
    {
        assert isTracing();
        return get().ttl;
    }

    public static boolean traceSinglePartitions()
    {
        return instance.get() != null && !instance.get().isRangeQuery();
    }

    public void setRangeQuery(boolean rangeQuery)
    {
        assert isTracing();
        get().setRangeQuery(rangeQuery);
    }

    /**
     * set traced keyspace into trace state which is later used to for billing to track source tenant at replicas.
     */
    public static void setupTracedKeyspace(CQLStatement statement)
    {
        if (!Tracing.isTracing())
            return;

        String keyspace = null;
        if (statement instanceof CQLStatement.SingleKeyspaceCqlStatement)
        {
            keyspace = ((CQLStatement.SingleKeyspaceCqlStatement) statement).keyspace();
        }

        if (keyspace == null && statement instanceof BatchStatement)
        {
            // for batch statement, just pick any keyspace, as it's only used to extract tenant id in BillingQueryInfoTracker
            List<ModificationStatement> batches = ((BatchStatement) statement).getStatements();
            if (batches.size() > 0)
                keyspace = batches.get(0).keyspace();
        }
        Tracing.instance.get().tracedKeyspace(keyspace);
    }

    /**
     * Indicates if the current thread's execution is being traced.
     */
    public static boolean isTracing()
    {
        return instance.get() != null;
    }

    public TimeUUID newSession(ClientState state, Map<String,ByteBuffer> customPayload)
    {
        return newSession(
                state,
                nextTimeUUID(),
                TraceType.QUERY,
                customPayload);
    }

    public TimeUUID newSession(ClientState state, TraceType traceType)
    {
        return newSession(
                state,
                nextTimeUUID(),
                traceType,
                Collections.EMPTY_MAP);
    }

    public TimeUUID newSession(ClientState state, TimeUUID sessionId, Map<String,ByteBuffer> customPayload)
    {
        return newSession(state, sessionId, TraceType.QUERY, customPayload);
    }

    /** This method is intended to be overridden in tracing implementations that need access to the customPayload */
    protected TimeUUID newSession(ClientState state, TimeUUID sessionId, TraceType traceType, Map<String,ByteBuffer> customPayload)
    {
        assert get() == null;

        TraceState ts = newTraceState(state, FBUtilities.getLocalAddressAndPort(), sessionId, traceType);
        set(ts);
        sessions.put(sessionId, ts);

        return sessionId;
    }

    public void doneWithNonLocalSession(TraceState state)
    {
        if (state.releaseReference() == 0)
            sessions.remove(state.sessionId);
    }


    /**
     * Stop the session and record its complete.  Called by coodinator when request is complete.
     */
    public void stopSession()
    {
        TraceState state = get();
        if (state == null) // inline isTracing to avoid implicit two calls to state.get()
        {
            logger.trace("request complete");
        }
        else
        {
            stopSessionImpl();

            state.stop();
            sessions.remove(state.sessionId);
            set(null);
        }
    }

    protected abstract void stopSessionImpl();

    public TraceState get()
    {
        return ExecutorLocals.current().traceState;
    }

    public TraceState get(TimeUUID sessionId)
    {
        return sessions.get(sessionId);
    }

    public void set(TraceState tls)
    {
        ExecutorLocals current = ExecutorLocals.current();
        ExecutorLocals.Impl.set(tls, current.clientWarnState, current.sensors, current.operationContext);
    }

    public TraceState begin(final String request, final Map<String, String> parameters)
    {
        return begin(request, null, parameters);
    }

    public abstract TraceState begin(String request, InetAddress client, Map<String, String> parameters);

    /**
     * Determines the tracing context from a message.  Does NOT set the threadlocal state.
     *
     * @param header The internode message header
     */
    public TraceState initializeFromMessage(final Message.Header header)
    {
        final TimeUUID sessionId = header.traceSession();
        if (sessionId == null)
            return null;

        TraceState ts = get(sessionId);
        if (ts != null && ts.acquireReference())
            return ts;

        TraceType traceType = header.traceType();

        ClientState clientState = TracingClientState.withTracedKeyspace(header.traceKeyspace());
        ts = newTraceState(clientState, header.from, sessionId, traceType);

        if (header.verb.isResponse())
        {
            // received a message for a session we've already closed out.  see CASSANDRA-5668
            return new ExpiredTraceState(ts);
        }
        else
        {
            sessions.put(sessionId, ts);
            return ts;
        }
    }

    /**
     * Record any tracing data, if enabled on this message.
     */
    public void traceOutgoingMessage(Message<?> message, int serializedSize, InetAddressAndPort sendTo)
    {
        try
        {
            final TimeUUID sessionId = message.traceSession();
            if (sessionId == null)
                return;

            String logMessage = String.format("Sending %s message to %s message size %d bytes", message.verb(), sendTo,
                                              serializedSize);

            TraceState state = get(sessionId);
            if (state == null) // session may have already finished; see CASSANDRA-5668
            {
                TraceType traceType = message.traceType();
                String traceKeyspace = message.header.traceKeyspace();
                ClientState clientState = TracingClientState.withTracedKeyspace(traceKeyspace);
                trace(clientState, sessionId.toBytes(), logMessage, traceType.getTTL());
            }
            else
            {
                state.trace(logMessage);
                if (message.verb().isResponse())
                    doneWithNonLocalSession(state);
            }
        }
        catch (Exception e)
        {
            logger.warn("failed to capture the tracing info for an outbound message to {}, ignoring", sendTo, e);
        }
    }

    public Map<ParamType, Object> addTraceHeaders(Map<ParamType, Object> addToMutable)
    {
        assert isTracing();

        addToMutable.put(ParamType.TRACE_SESSION, Tracing.instance.getSessionId());
        addToMutable.put(ParamType.TRACE_TYPE, Tracing.instance.getTraceType());
        String keyspace = Tracing.instance.get().tracedKeyspace();
        if (keyspace != null)
        {
            addToMutable.put(ParamType.TRACE_KEYSPACE, keyspace);
        }
        return addToMutable;
    }

    protected abstract TraceState newTraceState(
        ClientState state,
        InetAddressAndPort coordinator,
        TimeUUID sessionId,
        Tracing.TraceType traceType);

    // repair just gets a varargs method since it's so heavyweight anyway
    public static void traceRepair(String format, Object... args)
    {
        final TraceState state = instance.get();
        if (state == null) // inline isTracing to avoid implicit two calls to state.get()
            return;

        state.trace(format, args);
    }

    // normal traces get zero-, one-, two-, and three-argument overloads so common case doesn't need to create varargs array
    public static void trace(String message)
    {
        final TraceState state = instance.get();
        if (state == null) // inline isTracing to avoid implicit two calls to state.get()
            return;

        state.trace(message);
    }

    /**
     * Traces a message with one argument. If the argument is {@link Redactable}, the client gets it in clear and the
     * server logs get it redacted, exactly as with {@link #trace(String, Redactable)}. That overload behaves the same,
     * but it additionally allows to pass a lambda or a method reference without a cast, so prefer it for that case.
     */
    public static void trace(String format, Object arg)
    {
        final TraceState state = instance.get();
        if (state == null) // inline isTracing to avoid implicit two calls to state.get()
            return;

        state.trace(format, arg);
    }

    /**
     * Traces a message with two arguments.
     * If the argument is {@link Redactable}, the client gets them in clear and the server logs get them redacted.
     */
    public static void trace(String format, Object arg1, Object arg2)
    {
        final TraceState state = instance.get();
        if (state == null) // inline isTracing to avoid implicit two calls to state.get()
            return;

        state.trace(format, arg1, arg2);
    }

    /**
     * Traces a message with three arguments.
     * If the argument is {@link Redactable}, the client gets them in clear and the server logs get them redacted.
     */
    public static void trace(String format, Object arg1, Object arg2, Object arg3)
    {
        final TraceState state = instance.get();
        if (state == null) // inline isTracing to avoid implicit two calls to state.get()
            return;

        state.trace(format, arg1, arg2, arg3);
    }

    /**
     * Traces a message with multiple arguments.
     * If the argument is {@link Redactable}, the client gets them in clear and the server logs get them redacted.
     */
    public static void trace(String format, Object... args)
    {
        final TraceState state = instance.get();
        if (state == null) // inline isTracing to avoid implicit two calls to state.get()
            return;

        state.trace(format, args);
    }

    /**
     * Traces a message that can present itself either in clear or redacted, because it contains user data.
     * <p>
     * The client that requested the trace gets the message in clear, and the server logs get the redacted message.
     * The message is only converted to strings if there is an active tracing session.
     * <p>
     * Since {@link Redactable} is a functional interface, this overload allows to pass a lambda or a method reference.
     *
     * @param message the message
     */
    public static void trace(Redactable message)
    {
        final TraceState state = instance.get();
        if (state == null) // inline isTracing to avoid implicit two calls to state.get()
            return;

        state.trace(message);
    }

    /**
     * Traces a message with an argument that can present itself either in clear or redacted, such as user data.
     * <p>
     * The client that requested the trace gets the message with the argument in clear, and the server logs get the
     * message with the redacted argument. The argument is only converted to strings if there is an active tracing
     * session.
     * <p>
     * Since {@link Redactable} is a functional interface, this overload allows to pass a lambda or a method reference
     * without a cast, which is not possible with {@link #trace(String, Object)}.
     *
     * @param format the message format, with a single {@code {}} placeholder for the argument
     * @param redactable the argument
     */
    public static void trace(String format, Redactable redactable)
    {
        final TraceState state = instance.get();
        if (state == null) // inline isTracing to avoid implicit two calls to state.get()
            return;

        state.trace(format, redactable);
    }

    /**
     * Called for non-local traces (traces that are not initiated by local node == coordinator).
     */
    public abstract void trace(ClientState clientState, ByteBuffer sessionId, String message, int ttl);
}
