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
 */
package org.apache.cassandra.hints;

import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.WriteOrigin;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_HINTS_HANDLER;

/**
 * Verb handler used both for hint dispatch and streaming.
 * <p>
 * With the non-sstable format, we cannot just stream hint sstables on node decommission. So sometimes, at decommission
 * time, we might have to stream hints to a non-owning host (say, if the owning host B is down during decommission of host A).
 * In that case the handler just stores the received hint in its local hint store.
 */
public final class HintVerbHandler implements IVerbHandler<HintMessage>
{
    public static final IVerbHandler<HintMessage> instance = CUSTOM_HINTS_HANDLER.isPresent()
                                                             ? FBUtilities.construct(CUSTOM_HINTS_HANDLER.getString(),
                                                                                     "Custom Hint Verb Handler")
                                                             : new HintVerbHandler();

    private static final Logger logger = LoggerFactory.getLogger(HintVerbHandler.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1, TimeUnit.SECONDS);

    @Override
    public void doVerb(Message<HintMessage> message)
    {
        UUID hostId = message.payload.hostId;
        Hint hint = message.payload.hint;
        InetAddressAndPort address = HintsEndpointProvider.instance.endpointForHost(hostId);

        // If we see an unknown table id, it means the table, or one of the tables in the mutation, had been dropped.
        // In that case there is nothing we can really do, or should do, other than log it go on.
        // This will *not* happen due to a not-yet-seen table, because we don't transfer hints unless there
        // is schema agreement between the sender and the receiver.
        if (hint == null)
        {
            logger.trace("Failed to decode and apply a hint for {}: {} - table with id {} is unknown",
                         address,
                         hostId,
                         message.payload.unknownTableID);
            respond(message);
            return;
        }

        // We must perform validation before applying the hint, and there is no other place to do it other than here.
        try
        {
            hint.mutation.getPartitionUpdates().forEach(PartitionUpdate::validate);
        }
        catch (MarshalException e)
        {
            logger.warn("Failed to validate a hint for {}: {} - skipped", address, hostId);
            respond(message);
            return;
        }

        if (!hostId.equals(StorageService.instance.getLocalHostUUID()))
        {
            // the node is not the final destination of the hint (must have gotten it from a decommissioning node),
            // so just store it locally, to be delivered later.
            if (HintsService.instance.tryWrite(Collections.singleton(hostId), hint))
                respond(message);
            else
                respondRefused(message);
        }
        else if (!StorageProxy.instance.appliesLocally(hint.mutation))
        {
            // the topology has changed, and we are no longer a replica of the mutation - since we don't know which node(s)
            // it has been handed over to, re-address the hint to all replicas; see CASSANDRA-5902.
            // a hint no replica takes is acknowledged and dropped, as the write path drops a hint for these replicas
            // (StorageProxy.shouldHint): a failure would make the sender resend the page, and hold back its later
            // hints, until the hint expires; only a hint a DSE mode refuses is answered with a failure
            List<UUID> replicas = HintsService.instance.replicasToHint(hint);
            boolean stored = replicas.isEmpty() || HintsService.instance.tryWrite(replicas, hint);
            if (replicas.isEmpty())
                warnEvery(1, TimeUnit.MINUTES,
                          "Dropping a hint from {} for token {} in {}, which this node no longer owns: no replica " +
                          "takes a hint now (hinted handoff disabled for it, down past the hint window, at its hints " +
                          "size limit or not in the ring)",
                          message.from(),
                          hint.mutation.key().getToken(),
                          hint.mutation.getKeyspaceName());

            HintsService.instance.metrics.incrHintsReceivedForUnownedRanges();
            if (DatabaseDescriptor.getLogOutOfTokenRangeRequests())
            {
                // Log at most 1 message per second
                warnEvery(1, TimeUnit.SECONDS,
                          "Receiving hint(s) for token(s) neither owned nor pending. " +
                          "Example: from {} for token {} in {}.{}",
                          message.from(),
                          hint.mutation.key().getToken(),
                          hint.mutation.getKeyspaceName(),
                          hint.mutation.getPartitionUpdates().iterator().next().metadata().name);
            }

            if (stored)
                respond(message);
            else
                respondRefused(message);
        }
        else
        {
            // the common path - the node is both the destination and a valid replica for the hint.
            // The origin of a replayed hint is the node that held it, which is where the write was
            // coordinated from and so may well be another datacenter; Mutation.without preserves it across
            // the truncation filtering Hint.applyFuture does.
            hint.mutation.withOrigin(WriteOrigin.fromMessage(message));
            hint.applyFuture().addCallback(o -> respond(message), e -> logger.debug("Failed to apply hint", e));
        }
    }

    private static void respond(Message<HintMessage> respondTo)
    {
        MessagingService.instance().send(respondTo.emptyResponse(), respondTo.from());
    }

    /** Each statement has its own interval: NoSpamLogger.log applies the interval of the first call on the logger. */
    private static void warnEvery(long interval, TimeUnit unit, String message, Object... arguments)
    {
        if (logger.isWarnEnabled())
            noSpamLogger.getStatement(message, unit.toNanos(interval)).warn(arguments);
    }

    /** A hint the DSE 5.1 mode refused to store: the failure keeps it at the sender. */
    private static void respondRefused(Message<HintMessage> respondTo)
    {
        MessagingService.instance().send(respondTo.failureResponse(RequestFailureReason.UNKNOWN), respondTo.from());
    }
}
