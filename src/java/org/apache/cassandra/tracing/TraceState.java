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

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import com.google.common.base.Stopwatch;
import org.slf4j.helpers.MessageFormatter;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.TracingClientState;
import org.apache.cassandra.utils.progress.ProgressEvent;
import org.apache.cassandra.utils.progress.ProgressEventNotifier;
import org.apache.cassandra.utils.progress.ProgressListener;
import org.apache.cassandra.utils.redaction.Redactable;
import org.apache.cassandra.utils.redaction.Redaction;

/**
 * ThreadLocal state for a tracing session. The presence of an instance of this class as a ThreadLocal denotes that an
 * operation is being traced.
 */
public abstract class TraceState implements ProgressEventNotifier
{
    public final TimeUUID sessionId;
    public final InetAddressAndPort coordinator;
    public final Stopwatch watch;
    public final ByteBuffer sessionIdBytes;
    public final Tracing.TraceType traceType;
    public final int ttl;
    public final ClientState clientState;

    private boolean rangeQuery;
    private String tracedKeyspace;

    private boolean notify;
    private final List<ProgressListener> listeners = new CopyOnWriteArrayList<>();
    private String tag;

    public enum Status
    {
        IDLE,
        ACTIVE,
        STOPPED
    }

    private volatile Status status;

    // Multiple requests can use the same TraceState at a time, so we need to reference count.
    // See CASSANDRA-7626 for more details.
    private final AtomicInteger references = new AtomicInteger(1);

    protected TraceState(ClientState clientState, InetAddressAndPort coordinator, TimeUUID sessionId, Tracing.TraceType traceType)
    {
        assert coordinator != null;
        assert sessionId != null;

        this.clientState = clientState;
        this.coordinator = coordinator;
        this.sessionId = sessionId;
        sessionIdBytes = sessionId.toBytes();
        this.traceType = traceType;
        this.ttl = traceType.getTTL();
        watch = Stopwatch.createStarted();
        this.status = Status.IDLE;
    }

    /**
     * Activate notification with provided {@code tag} name.
     *
     * @param tag Tag name to add when emitting notification
     */
    public void enableActivityNotification(String tag)
    {
        assert traceType == Tracing.TraceType.REPAIR;
        notify = true;
        this.tag = tag;
    }

    @Override
    public void addProgressListener(ProgressListener listener)
    {
        assert traceType == Tracing.TraceType.REPAIR;
        listeners.add(listener);
    }

    @Override
    public void removeProgressListener(ProgressListener listener)
    {
        assert traceType == Tracing.TraceType.REPAIR;
        listeners.remove(listener);
    }

    public boolean isRangeQuery()
    {
        return rangeQuery;
    }

    public void setRangeQuery(boolean rangeQuery)
    {
        this.rangeQuery = rangeQuery;
    }

    /**
     * @return the keyspace being traced.
     */
    public @Nullable String tracedKeyspace()
    {
        if (clientState instanceof TracingClientState)
            return ((TracingClientState) clientState).tracedKeyspace();
        return tracedKeyspace;
    }

    /**
     * @param tracedKeyspace the keyspace being traced.
     */
    public void tracedKeyspace(String tracedKeyspace)
    {
        this.tracedKeyspace = tracedKeyspace;
    }

    public int elapsed()
    {
        long elapsed = watch.elapsed(TimeUnit.MICROSECONDS);
        return elapsed < Integer.MAX_VALUE ? (int) elapsed : Integer.MAX_VALUE;
    }

    public synchronized void stop()
    {
        waitForPendingEvents();

        status = Status.STOPPED;
        notifyAll();
    }

    /*
     * Returns immediately if there has been trace activity since the last
     * call, otherwise waits until there is trace activity, or until the
     * timeout expires.
     * @param timeout timeout in milliseconds
     * @return activity status
     */
    public synchronized Status waitActivity(long timeout)
    {
        if (status == Status.IDLE)
        {
            try
            {
                wait(timeout);
            }
            catch (InterruptedException e)
            {
                throw new UncheckedInterruptedException(e);
            }
        }
        if (status == Status.ACTIVE)
        {
            status = Status.IDLE;
            return Status.ACTIVE;
        }
        return status;
    }

    protected synchronized void notifyActivity()
    {
        status = Status.ACTIVE;
        notifyAll();
    }

    /**
     * Traces a message. If any of the arguments is {@link Redactable}, the message sent to the client is formatted
     * with the arguments in clear, and the message that can be written to the server logs is formatted with the
     * redacted arguments. The redacted message is only built if the implementation of this state asks for it.
     */
    public void trace(String format, Object arg)
    {
        if (arg instanceof Redactable)
            trace(format, (Redactable) arg);
        else
            trace(MessageFormatter.format(format, arg).getMessage());
    }

    /**
     * Traces a message that can present itself either in clear or redacted. The message sent to the client is the one
     * in clear, and the message that can be written to the server logs is the redacted one.
     */
    public void trace(Redactable message)
    {
        // the static type of the argument can select this overload even if its value is null
        if (message == null)
        {
            trace("null");
            return;
        }

        traceSensitive(message.toString(Redaction.NONE), () -> message.toString(Redaction.REDACT));
    }

    /**
     * Traces a message with a {@link Redactable} argument. The message sent to the client is formatted with the
     * argument in clear, and the message that can be written to the server logs is formatted with the redacted
     * argument. This overload skips the type checks of {@link #trace(String, Object)}.
     */
    public void trace(String format, Redactable arg)
    {
        // the static type of the argument can select this overload even if its value is null
        if (arg == null)
        {
            trace(MessageFormatter.format(format, null).getMessage());
            return;
        }

        traceSensitive(MessageFormatter.format(format, arg.toString(Redaction.NONE)).getMessage(),
                       () -> MessageFormatter.format(format, arg.toString(Redaction.REDACT)).getMessage());
    }

    /**
     * @see #trace(String, Redactable)
     */
    public void trace(String format, Object arg1, Object arg2)
    {
        if (arg1 instanceof Redactable || arg2 instanceof Redactable)
            traceSensitive(MessageFormatter.format(format, unwrap(arg1, Redaction.NONE), unwrap(arg2, Redaction.NONE)).getMessage(),
                           () -> MessageFormatter.format(format, unwrap(arg1, Redaction.REDACT), unwrap(arg2, Redaction.REDACT)).getMessage());
        else
            trace(MessageFormatter.format(format, arg1, arg2).getMessage());
    }

    /**
     * @see #trace(String, Redactable)
     */
    public void trace(String format, Object arg1, Object arg2, Object arg3)
    {
        if (arg1 instanceof Redactable || arg2 instanceof Redactable || arg3 instanceof Redactable)
            traceSensitive(MessageFormatter.arrayFormat(format, new Object[]{ unwrap(arg1, Redaction.NONE),
                                                                              unwrap(arg2, Redaction.NONE),
                                                                              unwrap(arg3, Redaction.NONE) }).getMessage(),
                           () -> MessageFormatter.arrayFormat(format, new Object[]{ unwrap(arg1, Redaction.REDACT),
                                                                                    unwrap(arg2, Redaction.REDACT),
                                                                                    unwrap(arg3, Redaction.REDACT) }).getMessage());
        else
            trace(MessageFormatter.arrayFormat(format, new Object[]{ arg1, arg2, arg3 }).getMessage());
    }

    /**
     * @see #trace(String, Redactable)
     */
    public void trace(String format, Object... args)
    {
        for (Object arg : args)
        {
            if (arg instanceof Redactable)
            {
                traceSensitive(MessageFormatter.arrayFormat(format, unwrap(args, Redaction.NONE)).getMessage(),
                               () -> MessageFormatter.arrayFormat(format, unwrap(args, Redaction.REDACT)).getMessage());
                return;
            }
        }

        trace(MessageFormatter.arrayFormat(format, args).getMessage());
    }

    public void trace(String message)
    {
        traceSensitive(message, message);
    }

    private static Object unwrap(Object arg, Redaction redaction)
    {
        return arg instanceof Redactable ? ((Redactable) arg).toString(redaction) : arg;
    }

    private static Object[] unwrap(Object[] args, Redaction redaction)
    {
        Object[] unwrapped = new Object[args.length];
        for (int i = 0; i < args.length; i++)
        {
            Object arg = args[i];
            unwrapped[i] = arg instanceof Redactable ? ((Redactable) arg).toString(redaction) : arg;
        }
        return unwrapped;
    }

    /**
     * Traces a message that contains sensitive data. The {@code message} is meant for the client that requested the
     * trace, so it is stored in the trace events and sent to the progress listeners. The {@code redactedMessage} is
     * the version of the message that is safe to be written to the server logs.
     *
     * @param sensitiveMessage the message for the client, possibly containing sensitive data
     * @param redactedMessage the same message without any sensitive data, so it can be written to logs
     */
    public void traceSensitive(String sensitiveMessage, String redactedMessage)
    {
        if (notify)
            notifyActivity();

        traceImpl(sensitiveMessage, redactedMessage);
        notifyListeners(sensitiveMessage);
    }

    /**
     * Same as {@link #traceSensitive(String, String)}, but the redacted message is only built if it is needed, which
     * is usually not the case, since it is only written to the logs when the trace level is enabled.
     * <p>
     * Prefer {@link #traceSensitive(String, String)} when the redacted message is already available, since it avoids
     * allocating the supplier.
     *
     * @param sensitiveMessage the message for the client, possibly containing sensitive data
     * @param redactedMessage supplier of the same message without any sensitive data, so it can be written to logs
     */
    public void traceSensitive(String sensitiveMessage, Supplier<String> redactedMessage)
    {
        if (notify)
            notifyActivity();

        traceImpl(sensitiveMessage, redactedMessage);
        notifyListeners(sensitiveMessage);
    }

    private void notifyListeners(String message)
    {
        for (ProgressListener listener : listeners)
        {
            listener.progress(tag, ProgressEvent.createNotification(message));
        }
    }

    protected abstract void traceImpl(String message);

    /**
     * Implementations that write trace messages to the server logs should override this method to log the
     * {@code redactedMessage} rather than the {@code sensitiveMessage}.
     * By default, it ignores the redacted message.
     */
    protected void traceImpl(String sensitiveMessage, String redactedMessage)
    {
        traceImpl(sensitiveMessage);
    }

    /**
     * Same as {@link #traceImpl(String, String)}, but the redacted message is provided lazily. Implementations that
     * write the redacted message to the server logs should override this method too, and call {@link Supplier#get()}
     * only if the message is actually going to be written, to avoid the cost of building it otherwise.
     * By default, it eagerly builds the redacted message and delegates to {@link #traceImpl(String, String)}, so
     * implementations that only override that method keep working.
     */
    protected void traceImpl(String sensitiveMessage, Supplier<String> redactedMessage)
    {
        traceImpl(sensitiveMessage, redactedMessage.get());
    }

    protected void waitForPendingEvents()
    {
        // if tracing events are asynchronous, then you can use this method to wait for them to complete
    }

    public boolean acquireReference()
    {
        while (true)
        {
            int n = references.get();
            if (n <= 0)
                return false;
            if (references.compareAndSet(n, n + 1))
                return true;
        }
    }

    public int releaseReference()
    {
        waitForPendingEvents();
        return references.decrementAndGet();
    }
}
