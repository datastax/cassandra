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

package org.apache.cassandra.repair.purge;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.PendingRangeMaps;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallbackWithFailure;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.RepairSession;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.repair.messages.PurgeCoverageRecord;
import org.apache.cassandra.repair.messages.PurgeCoverageRequest;
import org.apache.cassandra.repair.messages.PurgeCoverageResponse;
import org.apache.cassandra.repair.messages.RepairMessage;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.concurrent.AsyncFuture;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.ImmediateFuture;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPAIR_PURGE_COVERAGE_MARGIN_SECONDS;
import static org.apache.cassandra.net.Verb.PURGE_COVERAGE_RECORD_REQ;
import static org.apache.cassandra.net.Verb.PURGE_COVERAGE_REQ;

/**
 * The coordinator's side of recording a covering repair. Once a job has synced, and the repair as this node ran it can
 * cover deletions on every replica (see {@link #coverage}), it asks every participant, this node
 * included, whether its validation of the job applied the repair purge rule and when its validated data was fixed. If
 * every one did, it records the earliest of those times, less a margin for clock skew, with all of them, as the time
 * before which the job's ranges are covered. Nothing is sent for a table without only_purge_repair_covered_tombstones.
 * <p>
 * A round that fails, or a record a participant does not apply, never fails the repair: that node, or the whole range,
 * only purges later. Validation applies each node's own history, so two replicas whose histories differ build
 * different trees for the deletions between their bounds and stream them. That converges because the record goes to
 * every participant with the same value; a node that misses it only purges later, and causes one extra stream on the
 * next repair.
 * <p>
 * The steps are chained as {@link org.apache.cassandra.service.paxos.cleanup.PaxosCleanup} chains its own.
 */
public final class PurgeCoverageRecorder extends AsyncFuture<Boolean>
{
    private static final Logger logger = LoggerFactory.getLogger(PurgeCoverageRecorder.class);
    private static final AtomicBoolean warnedOfNegativeMargin = new AtomicBoolean();

    private final SharedContext ctx;
    private final RepairJobDesc desc;
    private final TableId table;
    private final Collection<InetAddressAndPort> participants;
    private final Set<UUID> participantHostIds;
    private final Executor executor;
    // what this completes with
    private volatile boolean recordSent;

    private PurgeCoverageRecorder(SharedContext ctx, RepairJobDesc desc, TableId table, Collection<InetAddressAndPort> participants,
                                  Set<UUID> participantHostIds, Executor executor)
    {
        this.ctx = ctx;
        this.desc = desc;
        this.table = table;
        this.participants = participants;
        this.participantHostIds = participantHostIds;
        this.executor = executor;
    }

    /**
     * Records the purge coverage of a job that has synced, if the repair covers deletions on every replica of its
     * ranges and every participant applied the rule. The record names the participants as {@link #coverage} checked
     * them.
     *
     * @param desc the job as its validation requests carried it: a participant looks up what its validation showed by
     *             it, and its hash depends on the order of the ranges
     * @param allEndpoints every participant of the job, this node included
     * @param ringAtStart what {@link RingAtStart#capture} told when the job started
     * @return a future that completes once the round has ended, with true if a record was sent; never exceptionally.
     * Already complete, with nothing sent, unless the repair covers deletions as this node ran it.
     */
    public static Future<Boolean> record(SharedContext ctx, RepairSession session, RepairJobDesc desc,
                                         ColumnFamilyStore cfs, Collection<InetAddressAndPort> allEndpoints,
                                         @Nullable RingAtStart ringAtStart)
    {
        try
        {
            Coverage coverage = coverage(session, desc, cfs, allEndpoints, ringAtStart, ctx.repair().registeredParentSession(desc));
            if (coverage.participants == null)
            {
                if (coverage.notCoveringReason != null)
                    logNotCovering(ctx, desc, cfs.metadata.id, coverage.notCoveringReason, null);
                return ImmediateFuture.success(false);
            }

            PurgeCoverageRecorder recorder = new PurgeCoverageRecorder(ctx, desc, cfs.metadata.id, allEndpoints, coverage.participants, session.taskExecutor);
            recorder.ask();
            return recorder;
        }
        catch (Throwable t)
        {
            // the job waits for the round, so it must end whatever happens
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn("{} Not recording the purge coverage of {}.{}", logPrefix(desc), desc.keyspace, desc.columnFamily, t);
            return ImmediateFuture.success(false);
        }
    }

    /**
     * Logs why the job does not record the purge coverage of its ranges, at WARN with the failure if its round failed,
     * and at INFO otherwise. Only the first job of the table in the repair whose round failed, and the first that does
     * not record for another reason, are logged, as a repair has a job of each table for each set of replicas, unless
     * the repair's parent session is no longer registered here to tell.
     */
    private static void logNotCovering(SharedContext ctx, RepairJobDesc desc, TableId table, String reason, @Nullable Throwable failure)
    {
        ActiveRepairService.ParentRepairSession parentSession = ctx.repair().registeredParentSession(desc);
        if (parentSession != null && !(failure == null ? parentSession.firstNotCoveringPurge(table)
                                                       : parentSession.firstFailedPurgeCoverageRound(table)))
            return;

        String which = parentSession == null ? "" : " (logged for the first such job of the table in repair #" + desc.parentSessionId + ')';
        if (failure == null)
            logger.info("{} Not recording the purge coverage of {}.{}: {}{}", logPrefix(desc), desc.keyspace, desc.columnFamily, reason, which);
        else
            logger.warn("{} Not recording the purge coverage of {}.{}: {}{}", logPrefix(desc), desc.keyspace, desc.columnFamily, reason, which, failure);
    }

    /**
     * Whether the repair, as this node coordinated it, can cover the deletions of the job's ranges on every replica: a
     * full repair, syncing data both ways between every pair of participants, which are exactly the natural replicas of
     * every token of the ranges, none of them pending, both when the job started and now, in a keyspace without transient
     * replicas, with no node joining, leaving or moving, no node's location or host id changing and no change of the
     * keyspace's replication since the repair started; and the flag and the table's option are on here.
     * Whether each participant validated with the rule applied is for it to tell.
     *
     * @param ringAtStart what {@link RingAtStart#capture} told when the job started
     * @param parentSession the repair's parent session as this node, its coordinator, registered it, if it still is
     * @return the host ids of the participants, as checked against the natural replicas, if the repair covers the
     * deletions, or else why not, unless the flag or the table's option is off
     */
    @VisibleForTesting
    static Coverage coverage(RepairSession session, RepairJobDesc desc, ColumnFamilyStore cfs,
                             Collection<InetAddressAndPort> allEndpoints, @Nullable RingAtStart ringAtStart,
                             @Nullable ActiveRepairService.ParentRepairSession parentSession)
    {
        if (!DatabaseDescriptor.getRepairCoveredTombstonePurgeEnabled() || !cfs.onlyPurgeRepairCoveredTombstones()
            || ringAtStart == null)
            return Coverage.NOT_ASKED;

        Coverage notCountingKind = notCountingKind(session);
        if (notCountingKind != null)
            return notCountingKind;

        // A transient replica only streams to the full replicas, so a deletion it missed never reaches it. Checked for the
        // keyspace, as the job's own list of transient replicas leaves out this node, and for the job, as the keyspace's
        // replication may have changed since the job started.
        if (cfs.keyspace.getReplicationStrategy().getReplicationFactor().hasTransientReplicas())
            return Coverage.notCovering("the keyspace has transient replicas");
        if (!session.state.commonRange.transEndpoints.isEmpty())
            return Coverage.notCovering("the job has transient replicas");

        // a forced repair left out a replica that was down
        if (session.state.commonRange.hasSkippedReplicas)
            return Coverage.notCovering("the forced repair left out a replica that was down");

        return ringAtStart.since(allReplicas(cfs.keyspace, desc.ranges, allEndpoints), cfs.keyspace, parentSession);
    }

    /**
     * Incremental repairs do not count. Preview and paxos-only repairs sync no data, push and pull repairs sync it one
     * way only, and the participants of an offline service repair are not taken from the ring.
     *
     * @return why a repair of the session's kind does not cover deletions, or null if it may
     */
    @Nullable
    private static Coverage notCountingKind(RepairSession session)
    {
        if (session.isIncremental)
            return Coverage.notCovering("an incremental repair does not count");
        if (session.previewKind.isPreview())
            return Coverage.notCovering("a preview repair syncs no data");
        if (session.paxosOnly)
            return Coverage.notCovering("a paxos-only repair syncs no data");
        if (session.pushRepair)
            return Coverage.notCovering("a push repair syncs data one way only");
        if (session.pullRepair)
            return Coverage.notCovering("a pull repair syncs data one way only");
        if (session.offlineService)
            return Coverage.notCovering("the participants of an offline service repair are not taken from the ring");
        return null;
    }

    /**
     * @return the host ids of the endpoints if they are exactly the natural replicas of every token of the ranges and no
     * token of them has a pending replica, or else why not. A -hosts, -dc or -local repair leaves replicas out without
     * telling, and the ring may have changed since the repair started: the replicas are checked at the upper bound of
     * each range and at each ring token within it, which between them tell the replicas of every token in it.
     */
    private static Coverage allReplicas(Keyspace keyspace, Collection<Range<Token>> ranges,
                                        Collection<InetAddressAndPort> endpoints)
    {
        AbstractReplicationStrategy strategy = keyspace.getReplicationStrategy();
        TokenMetadata tokenMetadata = strategy.getTokenMetadata();
        PendingRangeMaps pendingRanges = tokenMetadata.getPendingRanges(keyspace.getName());
        // one copy of the ring, taken after reading the pending ranges, as TableRepairPurgeHistory#effective takes it
        TokenMetadata ring = tokenMetadata.cloneOnlyTokenMap();

        Set<UUID> participants = hostIds(ring, endpoints);
        if (participants == null)
            return Coverage.notCovering("the host id of one of the participants " + endpoints + " is not known");

        for (Range<Token> range : ranges)
        {
            if (hasPendingReplica(range, pendingRanges))
                return Coverage.notCovering("the range " + range + " has a pending replica");
            if (!participants.equals(TableRepairPurgeHistory.replicasOf(range.right, strategy, ring, pendingRanges)))
                return notReplicasOf(endpoints, range.right, range);

            // the ring tokens in the range, in ring order from its lower bound, which is not in it, but for its upper
            // bound, checked above
            Iterator<Token> tokens = TokenMetadata.ringIterator(ring.sortedTokens(), range.left, false);
            while (tokens.hasNext())
            {
                Token token = tokens.next();
                if (token.equals(range.left) || token.equals(range.right))
                    continue;
                if (!range.contains(token))
                    break;
                if (!participants.equals(TableRepairPurgeHistory.replicasOf(token, strategy, ring, pendingRanges)))
                    return notReplicasOf(endpoints, token, range);
            }
        }
        return Coverage.covering(participants);
    }

    private static Coverage notReplicasOf(Collection<InetAddressAndPort> endpoints, Token token, Range<Token> range)
    {
        return Coverage.notCovering("the participants " + endpoints + " are not known to be the natural replicas of token " +
                                    token + " in the range " + range);
    }

    private static boolean hasPendingReplica(Range<Token> range, @Nullable PendingRangeMaps pendingRanges)
    {
        if (pendingRanges == null)
            return false;

        for (Map.Entry<Range<Token>, EndpointsForRange.Builder> pending : pendingRanges)
        {
            if (pending.getKey().intersects(range))
                return true;
        }
        return false;
    }

    @Nullable
    private static Set<UUID> hostIds(TokenMetadata ring, Collection<InetAddressAndPort> endpoints)
    {
        Set<UUID> hostIds = new HashSet<>();
        for (InetAddressAndPort endpoint : endpoints)
        {
            UUID hostId = ring.getHostId(endpoint);
            if (hostId == null)
                return null;
            hostIds.add(hostId);
        }
        return hostIds;
    }

    /**
     * What the ring told of a job's participants when it started: whether they were exactly the natural replicas of every
     * token of its ranges, none of them pending. When the job ends, they must still be, and neither the placement of data
     * nor the keyspace's replication may have changed since the repair started (see
     * {@link TokenMetadata#getPlacementChanges} and {@link Keyspace#getReplicationChanges}): the participants of a repair
     * during which a node joined and left again, moved and moved back, or the replication factor was raised and lowered
     * again, were the natural replicas at the job's start and at its end but not in between, and a deletion written in
     * between may reach one of them only after its validation, streamed by the change that undid the first one or
     * repaired by a read; so the job does not cover deletions. The changes are counted from the repair's start, as the
     * coordinator registered its parent session, not from the job's: a participant may validate for the job the snapshot
     * it took for an earlier job of the repair.
     * <p>
     * A node restarting with its tokens, location and host id unchanged changes neither count. A pending range is not
     * counted, as one that comes and goes does not change what the participants validate: a write succeeds only
     * once its consistency level's worth of natural replicas have acknowledged it besides the pending ones (see
     * {@link org.apache.cassandra.db.ConsistencyLevel#blockForWrite}), CL.ANY aside, and nothing a pending replica holds
     * is streamed to the natural replicas.
     */
    public static final class RingAtStart
    {
        private final Coverage replicas;

        private RingAtStart(Coverage replicas)
        {
            this.replicas = replicas;
        }

        /**
         * @param desc the job
         * @param allEndpoints every participant of the job, this node included
         * @return what the ring tells of the job's participants now, or, without reading it, why a repair of the
         * session's kind does not cover deletions; or null, reading nothing, if the flag or the table's option is off:
         * the job then records nothing
         */
        @Nullable
        public static RingAtStart capture(RepairSession session, ColumnFamilyStore cfs, RepairJobDesc desc,
                                          Collection<InetAddressAndPort> allEndpoints)
        {
            if (!DatabaseDescriptor.getRepairCoveredTombstonePurgeEnabled() || !cfs.onlyPurgeRepairCoveredTombstones())
                return null;

            try
            {
                Coverage notCountingKind = notCountingKind(session);
                return new RingAtStart(notCountingKind != null ? notCountingKind : allReplicas(cfs.keyspace, desc.ranges, allEndpoints));
            }
            catch (Throwable t)
            {
                // the job must run whatever happens
                JVMStabilityInspector.inspectThrowable(t);
                logger.warn("{} Not recording the purge coverage of {}.{}", logPrefix(desc), desc.keyspace, desc.columnFamily, t);
                return null;
            }
        }

        /**
         * A change is counted no later than a read can see it: the ring counts it under the lock it makes it under, and
         * the keyspace counts a change of its replication before it publishes the new strategy. So the counts, read here
         * after the ring and the strategy, include every change a read of them shows, the undoing of an earlier one
         * included. The counts the repair started with were read before the job read the ring at its start: a change
         * they include and that read did not show yet shows in the read here, unless it was undone, which is counted
         * after them.
         *
         * @param replicas what {@link #allReplicas} tells now
         * @param keyspace the keyspace whose ring and strategy {@link #allReplicas} read
         * @param parentSession the repair's parent session as this node, its coordinator, registered it, if it still is
         * @return the participants if they are the natural replicas they were when the job started, with no change of the
         * placement of data or of the keyspace's replication since the repair started, or else why not
         */
        private Coverage since(Coverage replicas, Keyspace keyspace, @Nullable ActiveRepairService.ParentRepairSession parentSession)
        {
            if (replicas.participants == null)
                return replicas;
            if (this.replicas.participants == null)
                return Coverage.notCovering("when the job started, " + this.replicas.notCoveringReason);
            if (!replicas.participants.equals(this.replicas.participants))
                return Coverage.notCovering("the host ids of the participants changed since the job started");
            if (parentSession == null)
                return Coverage.notCovering("the parent session of the repair is no longer registered on this node");
            if (keyspace.getReplicationStrategy().getTokenMetadata().getPlacementChanges() != parentSession.placementChangesAtStart)
                return Coverage.notCovering("a node joined, left or moved, or the location or host id of a node changed, since the repair started");
            if (keyspace.getReplicationChanges() != parentSession.replicationChangesAtStart)
                return Coverage.notCovering("the replication of the keyspace changed since the repair started");
            return replicas;
        }
    }

    /**
     * Whether the repair of a job, as this node coordinated it, covers the deletions of the job's ranges.
     */
    @VisibleForTesting
    static final class Coverage
    {
        // the flag or the table's option is off here, so the table did not ask, and nothing is said about it
        private static final Coverage NOT_ASKED = new Coverage(null, null);

        // the host ids of the participants, as checked against the natural replicas, if the repair covers the deletions
        @Nullable
        final Set<UUID> participants;
        // why the repair does not cover the deletions, unless it does or the table did not ask
        @Nullable
        final String notCoveringReason;

        private Coverage(@Nullable Set<UUID> participants, @Nullable String notCoveringReason)
        {
            this.participants = participants;
            this.notCoveringReason = notCoveringReason;
        }

        private static Coverage covering(Set<UUID> participants)
        {
            return new Coverage(participants, null);
        }

        private static Coverage notCovering(String reason)
        {
            return new Coverage(null, reason);
        }
    }

    /**
     * Each step after the first runs on the job's executor, not on the stage that delivered the last response or
     * failure, as the job does the rest of its work there and ends with this.
     */
    private void ask()
    {
        Responses.<PurgeCoverageResponse>send(ctx, PURGE_COVERAGE_REQ, new PurgeCoverageRequest(desc), participants)
                 .flatMap(this::recordIfAllApplied, executor)
                 .addCallback((ignored, failure) -> finish(failure), executor);
    }

    private Future<Void> recordIfAllApplied(Map<InetAddressAndPort, PurgeCoverageResponse> responses)
    {
        long earliestDataFixedAtSec = Long.MAX_VALUE;
        for (Map.Entry<InetAddressAndPort, PurgeCoverageResponse> response : responses.entrySet())
        {
            if (!response.getValue().ruleApplied)
            {
                logNotCovering(ctx, desc, table, response.getKey() + " did not validate it with the repair purge rule " +
                                                 "applied, has repair_covered_tombstone_purge_enabled off, no longer has " +
                                                 "the table, or no longer knows the repair", null);
                return ImmediateFuture.success(null);
            }
            earliestDataFixedAtSec = Math.min(earliestDataFixedAtSec, response.getValue().dataFixedAtSec);
        }

        // every participant validated all it had accepted before the earliest of the times
        long repairedBeforeSec = earliestDataFixedAtSec - marginSec();
        PurgeCoverageRecord record = new PurgeCoverageRecord(desc, repairedBeforeSec, participantHostIds);
        recordSent = true;
        return Responses.<NoPayload>send(ctx, PURGE_COVERAGE_RECORD_REQ, record, participants)
                        .map(acknowledged -> null);
    }

    /**
     * The margin for clock skew, or none if it is set negative: a record later than its own validation tells is one
     * every participant refuses.
     */
    private static long marginSec()
    {
        long marginSec = REPAIR_PURGE_COVERAGE_MARGIN_SECONDS.getLong();
        if (marginSec >= 0)
            return marginSec;

        if (warnedOfNegativeMargin.compareAndSet(false, true))
            logger.warn("Ignoring the negative {} of {}: a repair records the time its participants' data was fixed, with no " +
                        "margin for clock skew", REPAIR_PURGE_COVERAGE_MARGIN_SECONDS.getKey(), marginSec);
        return 0;
    }

    private void finish(@Nullable Throwable failure)
    {
        if (failure != null)
            logNotCovering(ctx, desc, table, "the purge coverage round failed, so its repair purge history may not advance", failure);
        trySuccess(recordSent);
    }

    private static String logPrefix(RepairJobDesc desc)
    {
        return PreviewKind.NONE.logPrefix(desc.sessionId);
    }

    /**
     * Sends a request to every participant and completes with their responses, as
     * {@link org.apache.cassandra.service.paxos.cleanup.PaxosStartPrepareCleanup} does. A request that times out is sent
     * again as the repair retries are configured, while the round is on (see
     * {@link RepairMessage#sendMessageWithRetries}). Fails as soon as one fails, or does not answer in time to its last
     * attempt, not waiting for the others. Each attempt has a callback of its own, dropped once it has timed out, so a
     * late answer to an earlier attempt is not delivered here, and each participant answers at most once. The responses
     * are delivered on REQUEST_RESPONSE, and a failure, such as an expiry, may be delivered on yet another thread.
     */
    private static final class Responses<T> extends AsyncFuture<Map<InetAddressAndPort, T>> implements RequestCallbackWithFailure<T>
    {
        private final Verb verb;
        private final Set<InetAddressAndPort> waitingResponse;
        private final Map<InetAddressAndPort, T> responses = new HashMap<>();

        private Responses(Verb verb, Collection<InetAddressAndPort> participants)
        {
            this.verb = verb;
            this.waitingResponse = new HashSet<>(participants);
        }

        static <T> Responses<T> send(SharedContext ctx, Verb verb, RepairMessage request, Collection<InetAddressAndPort> participants)
        {
            Responses<T> responses = new Responses<>(verb, participants);
            for (InetAddressAndPort participant : participants)
                RepairMessage.sendMessageWithRetries(ctx, RepairMessage.notDone(responses), request, verb, participant, responses);
            return responses;
        }

        @Override
        public synchronized void onResponse(Message<T> msg)
        {
            if (isDone())
                return;

            if (!waitingResponse.remove(msg.from()))
            {
                // the round must end whatever it is answered, as the job waits for it
                tryFailure(new IllegalStateException("Unexpected response to " + verb + " from " + msg.from() +
                                                     ", which is not a participant or has answered already"));
                return;
            }

            responses.put(msg.from(), msg.payload);
            if (waitingResponse.isEmpty())
                trySuccess(responses);
        }

        @Override
        public void onFailure(InetAddressAndPort from, RequestFailureReason reason)
        {
            tryFailure(new RuntimeException(verb + " to " + from + " failed: " + reason));
        }
    }
}
