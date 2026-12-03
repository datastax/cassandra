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
package org.apache.cassandra.repair;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.concurrent.Future;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.repair.messages.CleanupMessage;
import org.apache.cassandra.repair.messages.FailSession;
import org.apache.cassandra.repair.messages.PrepareMessage;
import org.apache.cassandra.repair.messages.RepairMessage;
import org.apache.cassandra.repair.messages.StatusRequest;
import org.apache.cassandra.repair.messages.StatusResponse;
import org.apache.cassandra.repair.messages.SyncRequest;
import org.apache.cassandra.repair.messages.ValidationRequest;
import org.apache.cassandra.repair.state.AbstractCompletable;
import org.apache.cassandra.repair.state.AbstractState;
import org.apache.cassandra.repair.state.Completable;
import org.apache.cassandra.repair.state.ParticipateState;
import org.apache.cassandra.repair.state.SyncState;
import org.apache.cassandra.repair.state.ValidationState;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.net.Verb.CLEANUP_MSG;
import static org.apache.cassandra.net.Verb.FAILED_SESSION_MSG;
import static org.apache.cassandra.net.Verb.FINALIZE_COMMIT_MSG;
import static org.apache.cassandra.net.Verb.FINALIZE_PROMISE_MSG;
import static org.apache.cassandra.net.Verb.FINALIZE_PROPOSE_MSG;
import static org.apache.cassandra.net.Verb.PREPARE_CONSISTENT_REQ;
import static org.apache.cassandra.net.Verb.PREPARE_CONSISTENT_RSP;
import static org.apache.cassandra.net.Verb.PREPARE_MSG;
import static org.apache.cassandra.net.Verb.SNAPSHOT_MSG;
import static org.apache.cassandra.net.Verb.STATUS_REQ;
import static org.apache.cassandra.net.Verb.STATUS_RSP;
import static org.apache.cassandra.net.Verb.SYNC_REQ;
import static org.apache.cassandra.net.Verb.VALIDATION_REQ;

/**
 * Handles all repair related message.
 *
 * @since 2.0
 */
public class RepairMessageVerbHandler implements IVerbHandler<RepairMessage>
{
    private static class Holder
    {
        private static final RepairMessageVerbHandler instance = new RepairMessageVerbHandler();
    }

    public static RepairMessageVerbHandler instance()
    {
        return Holder.instance;
    }

    private final SharedContext ctx;

    @VisibleForTesting
    public RepairMessageVerbHandler()
    {
        this(SharedContext.Global.instance);
    }

    public RepairMessageVerbHandler(SharedContext ctx)
    {
        this.ctx = ctx;
    }

    private static final Logger logger = LoggerFactory.getLogger(RepairMessageVerbHandler.class);

    /** The refusal of an incremental repair in {@code storage_compatibility_mode: DSE_5_1}. */
    @VisibleForTesting
    static final String INCREMENTAL_REPAIR_IN_DSE51_STORAGE_MODE =
        "incremental repair is refused in storage_compatibility_mode DSE_5_1: the big me sstables this node writes " +
        "for DSE 5.1 cannot be marked pending repair, so they cannot be anticompacted; use a full repair (nodetool " +
        "repair -full, coordinated by a node without the mode, with stream_entire_sstables: false on every node " +
        "without the mode) until the switch to storage_compatibility_mode UPGRADING and the big me sstables of this " +
        "node are rewritten (nodetool " +
        "upgradesstables)";

    private boolean isIncremental(TimeUUID sessionID)
    {
        return ctx.repair().consistent.local.isSessionInProgress(sessionID);
    }

    private PreviewKind previewKind(TimeUUID sessionID) throws NoSuchRepairSessionException
    {
        ActiveRepairService.ParentRepairSession prs = ctx.repair().getParentRepairSession(sessionID);
        return prs != null ? prs.previewKind : PreviewKind.NONE;
    }

    @Override
    public void doVerb(final Message<RepairMessage> message)
    {
        // TODO add cancel/interrupt message
        RepairJobDesc desc = message.payload.desc;
        try
        {
            if (message.verb() == PREPARE_MSG)
            {
                PrepareMessage prepareMessage = (PrepareMessage) message.payload;
                logger.debug("Preparing, {}", prepareMessage);
                ParticipateState state = new ParticipateState(ctx.clock(), message.from(), prepareMessage);
                if (!ctx.repair().register(state))
                {
                    replyDedup(ctx.repair().participate(state.id), message);
                    return;
                }
                // the sstables of the DSE 5.1 storage mode (big me) cannot be marked pending repair: incremental
                // repair, which anticompacts, is refused there, whoever coordinates it, before any other check, so
                // that the operator gets the reason that holds
                if (prepareMessage.isIncremental && !prepareMessage.previewKind.isPreview()
                    && DatabaseDescriptor.getStorageCompatibilityMode() == StorageCompatibilityMode.DSE_5_1)
                {
                    DseCompatRefusals.refused("repair");
                    state.phase.fail(INCREMENTAL_REPAIR_IN_DSE51_STORAGE_MODE);
                    // refused by policy, not failed: the coordinator gets a failure response, the reason is logged
                    // here, once per repair session
                    logger.warn("Refused the prepare of the repair session {} from {}: {}",
                                prepareMessage.parentRepairSession, message.from(),
                                INCREMENTAL_REPAIR_IN_DSE51_STORAGE_MODE);
                    sendFailureResponse(message);
                    return;
                }

                if (!ctx.repair().verifyCompactionsPendingThreshold(prepareMessage.parentRepairSession, prepareMessage.previewKind))
                {
                    // error is logged in verifyCompactionsPendingThreshold
                    state.phase.fail("Too many pending compactions");

                    sendFailureResponse(message);
                    return;
                }

                List<ColumnFamilyStore> columnFamilyStores = new ArrayList<>(prepareMessage.tableIds.size());
                for (TableId tableId : prepareMessage.tableIds)
                {
                    ColumnFamilyStore columnFamilyStore = ColumnFamilyStore.getIfExists(tableId);
                    if (columnFamilyStore == null)
                    {
                        String reason = String.format("Table with id %s was dropped during prepare phase of repair",
                                                      tableId);
                        state.phase.fail(reason);
                        logErrorAndSendFailureResponse(reason, message);
                        return;
                    }
                    columnFamilyStores.add(columnFamilyStore);
                }
                state.phase.accept();
                ctx.repair().registerParentRepairSession(prepareMessage.parentRepairSession,
                                                                message.from(),
                                                                columnFamilyStores,
                                                                prepareMessage.ranges,
                                                                prepareMessage.isIncremental,
                                                                prepareMessage.repairedAt,
                                                                prepareMessage.isGlobal,
                                                                prepareMessage.previewKind);
                sendAck(message);
            }
            else if (message.verb() == SNAPSHOT_MSG)
            {
                logger.debug("Snapshotting {}", desc);
                ParticipateState state = ctx.repair().participate(desc.parentSessionId);
                if (state == null)
                {
                    logErrorAndSendFailureResponse("Unknown repair " + desc.parentSessionId, message);
                    return;
                }
                final ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(desc.keyspace, desc.columnFamily);
                if (cfs == null)
                {
                    String reason = String.format("Table %s.%s was dropped during snapshot phase of repair %s",
                                                  desc.keyspace, desc.columnFamily, desc.parentSessionId);
                    state.phase.fail(reason);
                    logErrorAndSendFailureResponse(reason, message);
                    return;
                }

                ActiveRepairService.ParentRepairSession prs = ctx.repair().getParentRepairSession(desc.parentSessionId);
                if (prs.setHasSnapshots())
                {
                    state.getOrCreateJob(desc).snapshot();
                    TableRepairManager repairManager = cfs.getRepairManager();
                    if (prs.isGlobal)
                    {
                        repairManager.snapshot(desc.parentSessionId.toString(), prs.getRanges(), false);
                    }
                    else
                    {
                        repairManager.snapshot(desc.parentSessionId.toString(), desc.ranges, true);
                    }
                    logger.debug("Enqueuing response to snapshot request {} to {}", desc.sessionId, message.from());
                }
                sendAck(message);
            }
            else if (message.verb() == VALIDATION_REQ)
            {
                ValidationRequest validationRequest = (ValidationRequest) message.payload;
                logger.debug("Validating {}", validationRequest);

                ParticipateState participate = ctx.repair().participate(desc.parentSessionId);
                if (participate == null)
                {
                    logErrorAndSendFailureResponse("Unknown repair " + desc.parentSessionId, message);
                    return;
                }

                ValidationState vState = new ValidationState(ctx.clock(), desc, message.from());
                if (!register(message, participate, vState,
                              participate::register,
                              (d, i) -> participate.validation(d)))
                    return;
                try
                {
                    // trigger read-only compaction
                    ColumnFamilyStore store = ColumnFamilyStore.getIfExists(desc.keyspace, desc.columnFamily);
                    if (store == null)
                    {
                        String msg = String.format("Table %s.%s was dropped during validation phase of repair %s", desc.keyspace, desc.columnFamily, desc.parentSessionId);
                        vState.phase.fail(msg);
                        logErrorAndSendFailureResponse(msg, message);
                        return;
                    }

                    try
                    {
                        ctx.repair().consistent.local.maybeSetRepairing(desc.parentSessionId);
                    }
                    catch (Throwable t)
                    {
                        JVMStabilityInspector.inspectThrowable(t);
                        vState.phase.fail(t.toString());
                        logErrorAndSendFailureResponse(t.toString(), message);
                        return;
                    }
                    PreviewKind previewKind;
                    try
                    {
                        previewKind = previewKind(desc.parentSessionId);
                    }
                    catch (NoSuchRepairSessionException e)
                    {
                        logger.warn("Parent repair session {} has been removed, failing repair", desc.parentSessionId);
                        vState.phase.fail(e);
                        sendFailureResponse(message);
                        return;
                    }
                    vState.phase.accept();
                    sendAck(message);

                    Validator validator = new Validator(ctx, vState, validationRequest.nowInSec,
                                                        isIncremental(desc.parentSessionId), previewKind);
                    if (acceptMessage(ctx, validationRequest, message.from()))
                    {
                        Future<?> validationFuture = ctx.validationManager().submitValidation(store, validator);
                        ParentRepairSessionListener.instance.onValidation(desc, validationFuture);
                    }
                    else
                    {
                        validator.fail(new RepairOutOfTokenRangeException(validationRequest.desc.ranges));
                    }
                }
                catch (Throwable t)
                {
                    vState.phase.fail(t);
                    throw t;
                }
            }
            else if (message.verb() == SYNC_REQ)
            {
                // forwarded sync request
                SyncRequest request = (SyncRequest) message.payload;
                logger.debug("Syncing {}", request);

                ParticipateState participate = ctx.repair().participate(desc.parentSessionId);
                if (participate == null)
                {
                    logErrorAndSendFailureResponse("Unknown repair " + desc.parentSessionId, message);
                    return;
                }
                SyncState state = new SyncState(ctx.clock(), desc, request.initiator, request.src, request.dst);
                if (!register(message, participate, state,
                              participate::register,
                              participate::sync))
                    return;
                state.phase.accept();
                StreamingRepairTask task = new StreamingRepairTask(ctx, state, desc,
                                                                   request.initiator,
                                                                   request.src,
                                                                   request.dst,
                                                                   request.ranges,
                                                                   isIncremental(desc.parentSessionId) ? desc.parentSessionId : null,
                                                                   request.previewKind,
                                                                   request.asymmetric);
                Future<?> syncFuture = task.execute();
                ParentRepairSessionListener.instance.onSync(desc, syncFuture);
                sendAck(message);
            }
            else if (message.verb() == CLEANUP_MSG)
            {
                CleanupMessage cleanup = (CleanupMessage) message.payload;
                logger.debug("Cleaning up parent repair session {}", cleanup.parentRepairSession);
                ParticipateState state = ctx.repair().participate(cleanup.parentRepairSession);
                if (state != null)
                    state.phase.success("Cleanup message recieved");
                ctx.repair().removeParentRepairSession(cleanup.parentRepairSession);
                sendAck(message);
            }
            else if (message.verb() == PREPARE_CONSISTENT_REQ)
            {
                ctx.repair().consistent.local.handlePrepareMessage(message);
            }
                else if (message.verb() == PREPARE_CONSISTENT_RSP)
            {
                ctx.repair().consistent.coordinated.handlePrepareResponse(message);
            }
            else if (message.verb() == FINALIZE_PROPOSE_MSG)
            {
                ctx.repair().consistent.local.handleFinalizeProposeMessage(message);
            }
            else if (message.verb() == FINALIZE_PROMISE_MSG)
            {
                ctx.repair().consistent.coordinated.handleFinalizePromiseMessage(message);
            }
            else if (message.verb() == FINALIZE_COMMIT_MSG)
            {
                ctx.repair().consistent.local.handleFinalizeCommitMessage(message);
            }
            else if (message.verb() == FAILED_SESSION_MSG)
            {
                FailSession failure = (FailSession) message.payload;
                sendAck(message);
                ParticipateState p = ctx.repair().participate(failure.sessionID);
                if (p != null)
                    p.phase.fail("Failure message from " + message.from());
                ctx.repair().consistent.coordinated.handleFailSessionMessage(failure);
                ctx.repair().consistent.local.handleFailSessionMessage(message.from(), failure);
            }
            else if (message.verb() == STATUS_REQ)
            {
                ctx.repair().consistent.local.handleStatusRequest(message.from(), (StatusRequest) message.payload);
            }
            else if (message.verb() == STATUS_RSP)
            {
                ctx.repair().consistent.local.handleStatusResponse(message.from(), (StatusResponse) message.payload);
            }
            else
            {
                    ctx.repair().handleMessage(message);
            }
        }
        catch (Exception e)
        {
            if (desc != null && desc.parentSessionId != null)
            {
                logger.error("Got error processing {}, removing parent repair session {}", message.verb(), desc.parentSessionId);
                ParticipateState parcipate = ctx.repair().participate(desc.parentSessionId);
                if (parcipate != null)
                    parcipate.phase.fail(e);
                ctx.repair().removeParentRepairSession(desc.parentSessionId);
            }
            else
                logger.error("Got error processing {}, removing parent repair session", message.verb());
            throw new RuntimeException(e);
        }
    }

    private <I, T extends AbstractState<?, I>> boolean register(Message<RepairMessage> message,
                                                                ParticipateState participate,
                                                                T vState,
                                                                Function<T, ParticipateState.RegisterStatus> register,
                                                                BiFunction<RepairJobDesc, I, T> getter)
    {
        ParticipateState.RegisterStatus registerStatus = register.apply(vState);
        switch (registerStatus)
        {
            case ACCEPTED:
                return true;
            case EXISTS:
                logger.debug("Duplicate validation message found for parent={}, validation={}", participate.id, vState.id);
                replyDedup(getter.apply(message.payload.desc, vState.id), message);
                return false;
            case ALREADY_COMPLETED:
            case STATUS_REJECTED:
                // the repair is complete (most likely failed as we don't know success always), or is at a later phase such as sync
                // so send a nack saying that the validation could not be accepted
                sendFailureResponse(message);
                return false;
            default:
                throw new IllegalStateException("Unexpected status: " + registerStatus);
        }
    }

    private enum DedupResult { UNKNOWN, ACCEPT, REJECT }

    private static DedupResult dedupResult(AbstractCompletable<?> state)
    {
        AbstractCompletable.Status status = state.getCompletionStatus();
        switch (status)
        {
            case INIT:
                return DedupResult.UNKNOWN;
            case ACCEPTED:
                return DedupResult.ACCEPT;
            case COMPLETED:
                return state.getResult().kind == Completable.Result.Kind.FAILURE ? DedupResult.REJECT: DedupResult.ACCEPT;
            default:
                throw new IllegalStateException("Unknown status: " + state);
        }
    }

    private void replyDedup(AbstractCompletable<?> state, Message<RepairMessage> message)
    {
        if (state == null)
            throw new IllegalStateException("State is null");
        DedupResult result = dedupResult(state);
        switch (result)
        {
            case ACCEPT:
                sendAck(message);
                break;
            case REJECT:
                sendFailureResponse(message);
                break;
            case UNKNOWN:
                break;
            default:
                throw new IllegalStateException("Unknown result: " + result);
        }
    }

    private void logErrorAndSendFailureResponse(String errorMessage, Message<?> respondTo)
    {
        logger.error(errorMessage);
        sendFailureResponse(respondTo);
    }

    private void sendFailureResponse(Message<?> respondTo)
    {
        RepairMessage.sendFailureResponse(ctx, respondTo);
    }

    private void sendAck(Message<RepairMessage> message)
    {
        RepairMessage.sendAck(ctx, message);
    }

    private static boolean acceptMessage(SharedContext ctx, final ValidationRequest validationRequest, final InetAddressAndPort from)
    {
        boolean outOfRangeTokenLogging = DatabaseDescriptor.getLogOutOfTokenRangeRequests();
        boolean outOfRangeTokenRejection = DatabaseDescriptor.getRejectOutOfTokenRangeRequests();

        if (!outOfRangeTokenLogging && !outOfRangeTokenRejection)
            return true;

        return StorageService.instance.getNormalizedRanges(validationRequest.desc.keyspace, ctx.broadcastAddressAndPort())
                                      .validateRangeRequest(validationRequest.desc.ranges,
                                                            "RepairSession #" + validationRequest.desc.parentSessionId,
                                                            "validation request",
                                                            from);
    }
}
