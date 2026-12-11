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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExternalResource;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.RetrySpec;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.PendingRangeMaps;
import org.apache.cassandra.net.ConnectionType;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.RequestCallback;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.repair.CommonRange;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.RepairSession;
import org.apache.cassandra.repair.Scheduler;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.repair.messages.PurgeCoverageRecord;
import org.apache.cassandra.repair.messages.PurgeCoverageRequest;
import org.apache.cassandra.repair.messages.PurgeCoverageResponse;
import org.apache.cassandra.repair.messages.RepairOption;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPAIR_ALWAYS_CONSIDER_TIMEOUTS_SUPPORTED;
import static org.apache.cassandra.config.CassandraRelevantProperties.REPAIR_PURGE_COVERAGE_MARGIN_SECONDS;
import static org.apache.cassandra.net.Verb.PURGE_COVERAGE_RECORD_REQ;
import static org.apache.cassandra.net.Verb.PURGE_COVERAGE_REQ;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.alterReplicationFactor;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.compaction;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.flagOn;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.range;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.registerFullRepair;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.t;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * What makes the coordinator ask the participants of a job that has synced whether it covers deletions, and the round
 * of asking and recording, with the messages it sends captured and answered here.
 * <p>
 * The ring has three nodes, this one with token 0 and the others with 100 and 200, and the keyspace replication factor
 * 3, so all three are the natural replicas of every token. Each test of a condition flips that one condition from the
 * covering repair of {@link #allConditionsMetCovers}.
 */
public class PurgeCoverageRecorderTest extends CQLTester
{
    private static final List<Range<Token>> RANGES = ImmutableList.of(range(0, 100));

    @Rule
    public final ExternalResource flag = flagOn();
    @Rule
    public final FakeRing ring = FakeRing.empty();

    private final List<RepairSession> sessions = new ArrayList<>();
    private final InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
    private final InetAddressAndPort node2 = FakeRing.address("127.0.0.2");
    private final InetAddressAndPort node3 = FakeRing.address("127.0.0.3");
    private final InetAddressAndPort node4 = FakeRing.address("127.0.0.4");
    private final UUID hostId2 = UUID.randomUUID();
    private final UUID hostId3 = UUID.randomUUID();
    private UUID hostId1;
    private ColumnFamilyStore cfs;

    @Before
    public void ringOfThreeAndTableWithOption()
    {
        hostId1 = SystemKeyspace.getLocalHostId();
        ring.join(local, hostId1, 0);
        ring.join(node2, hostId2, 100);
        ring.join(node3, hostId3, 200);

        cfs = createTable(true);
    }

    @After
    public void shutDownSessions()
    {
        sessions.forEach(session -> session.forceShutdown(new RuntimeException("The test is over")));
        sessions.forEach(session -> ActiveRepairService.instance().removeParentRepairSession(session.state.parentRepairSession));
    }

    private ColumnFamilyStore createTable(boolean onlyPurgeRepairCovered)
    {
        return createTableReplicated("'3'", onlyPurgeRepairCovered ? " WITH " + compaction(true) : "");
    }

    private ColumnFamilyStore createTableReplicated(String replicationFactor, String options)
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " +
                                         replicationFactor + '}');
        createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int)" + options);
        return getCurrentColumnFamilyStore(keyspace);
    }

    /**
     * A table with the option in a keyspace with one transient replica of three.
     */
    private ColumnFamilyStore createTableWithTransientReplica()
    {
        return createTableReplicated("'3/1'", " WITH read_repair = 'NONE' AND " + compaction(true));
    }

    /**
     * A session of a full, parallel repair of the table with the other two nodes, with the given repair options on top,
     * and its parent session registered.
     */
    private RepairSession session(Map<String, String> options, Set<InetAddressAndPort> neighbours,
                                  Set<InetAddressAndPort> transientNeighbours, boolean hasSkippedReplicas, List<Range<Token>> ranges)
    {
        Map<String, String> allOptions = new HashMap<>();
        allOptions.put(RepairOption.PARALLELISM_KEY, "parallel");
        allOptions.put(RepairOption.INCREMENTAL_KEY, "false");
        allOptions.putAll(options);
        RepairOption option = RepairOption.parse(allOptions, Murmur3Partitioner.instance);
        CommonRange commonRange = new CommonRange(neighbours, transientNeighbours, ranges, hasSkippedReplicas);
        // the parent session, as this node registers it when it coordinates the repair
        TimeUUID parentId = registerFullRepair(cfs, ranges);
        RepairSession session = new RepairSession(SharedContext.Global.instance, new Scheduler.NoopScheduler(), parentId,
                                                  commonRange, cfs.getKeyspaceName(), option, option.isIncremental(), cfs.getTableName());
        sessions.add(session);
        return session;
    }

    private RepairSession session(Map<String, String> options, Set<InetAddressAndPort> neighbours, boolean hasSkippedReplicas)
    {
        return session(options, neighbours, Collections.emptySet(), hasSkippedReplicas, RANGES);
    }

    private RepairSession session(Map<String, String> options)
    {
        return session(options, ImmutableSet.of(node2, node3), false);
    }

    private RepairSession coveringSession(long left, long right)
    {
        return session(Collections.emptyMap(), ImmutableSet.of(node2, node3), Collections.emptySet(), false,
                       ImmutableList.of(range(left, right)));
    }

    private RepairSession coveringSession()
    {
        return session(Collections.emptyMap());
    }

    /**
     * The job of the session for the table, as {@link org.apache.cassandra.repair.RepairJob} creates it.
     */
    private RepairJobDesc desc(RepairSession session)
    {
        return new RepairJobDesc(session.state.parentRepairSession, session.getId(), cfs.getKeyspaceName(),
                                 cfs.getTableName(), session.ranges());
    }

    /**
     * The participants of the job, this node last, as {@link org.apache.cassandra.repair.RepairJob} lists them.
     */
    private List<InetAddressAndPort> allEndpoints(RepairSession session)
    {
        List<InetAddressAndPort> endpoints = new ArrayList<>(session.endpoints());
        endpoints.add(local);
        return endpoints;
    }

    /**
     * What the job of the session captures of the ring now, as {@link org.apache.cassandra.repair.RepairJob} does when it
     * starts.
     */
    private PurgeCoverageRecorder.RingAtStart ringAtStart(RepairSession session)
    {
        return PurgeCoverageRecorder.RingAtStart.capture(session, cfs, desc(session), allEndpoints(session));
    }

    /**
     * Whether the session covers deletions, with the ring as it is now since its job started.
     */
    private boolean covers(RepairSession session)
    {
        return covers(session, ringAtStart(session));
    }

    private boolean covers(RepairSession session, PurgeCoverageRecorder.RingAtStart ringAtStart)
    {
        return coverage(session, ringAtStart).participants != null;
    }

    /**
     * Asserts that the session does not cover deletions, with the ring as it is now since its job started.
     *
     * @return why not, or null if the table did not ask
     */
    private String whyNotCovering(RepairSession session)
    {
        return whyNotCovering(session, ringAtStart(session));
    }

    private String whyNotCovering(RepairSession session, PurgeCoverageRecorder.RingAtStart ringAtStart)
    {
        PurgeCoverageRecorder.Coverage coverage = coverage(session, ringAtStart);
        assertNull(coverage.participants);
        return coverage.notCoveringReason;
    }

    private PurgeCoverageRecorder.Coverage coverage(RepairSession session, PurgeCoverageRecorder.RingAtStart ringAtStart)
    {
        RepairJobDesc desc = desc(session);
        return PurgeCoverageRecorder.coverage(session, desc, cfs, allEndpoints(session), ringAtStart,
                                              ActiveRepairService.instance().registeredParentSession(desc));
    }

    @Test
    public void allConditionsMetCovers()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.Coverage coverage = coverage(session, ringAtStart(session));
        assertEquals(ImmutableSet.of(hostId1, hostId2, hostId3), coverage.participants);
        assertNull(coverage.notCoveringReason);
    }

    @Test
    public void subRangeAndWrappingRangeCover()
    {
        assertTrue("(10, 50]", covers(coveringSession(10, 50)));
        assertTrue("(200, 0]", covers(coveringSession(200, 0)));
    }

    @Test
    public void flagOffDoesNotCover()
    {
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);
        // the table did not ask, so there is nothing to tell
        assertNull(whyNotCovering(coveringSession()));
    }

    @Test
    public void optionOffDoesNotCover()
    {
        cfs = createTable(false);
        assertNull(whyNotCovering(coveringSession()));
    }

    @Test
    public void repairKindsThatDoNotCountDoNotCover()
    {
        Map<String, Map<String, String>> repairs = ImmutableMap.of(
            "incremental", ImmutableMap.of(RepairOption.INCREMENTAL_KEY, "true"),
            "preview", ImmutableMap.of(RepairOption.PREVIEW, "ALL"),
            "paxos-only", ImmutableMap.of(RepairOption.PAXOS_ONLY_KEY, "true"),
            "push", ImmutableMap.of(RepairOption.PUSH_REPAIR_KEY, "true"),
            // must name two hosts and a range; the participants are those of the session all the same
            "pull", ImmutableMap.of(RepairOption.PULL_REPAIR_KEY, "true",
                                    RepairOption.HOSTS_KEY, local.getHostAddress(false) + ',' + node2.getHostAddress(false),
                                    RepairOption.RANGES_KEY, "0:100"),
            "offline service", ImmutableMap.of(RepairOption.OFFLINE_SERVICE, "true"));
        repairs.forEach((repair, options) -> {
            String reason = whyNotCovering(session(options));
            assertTrue(repair + ": " + reason, reason.contains(' ' + repair + " repair "));
        });
    }

    @Test
    public void transientReplicaDoesNotCover()
    {
        // a transient replica only streams to a full one, never the other way, and transient ones not to each other, so
        // not every pair syncs
        cfs = createTableWithTransientReplica();
        assertTrue(cfs.keyspace.getReplicationStrategy().getReplicationFactor().hasTransientReplicas());
        assertEquals("the keyspace has transient replicas",
                     whyNotCovering(session(Collections.emptyMap(), ImmutableSet.of(node2, node3), ImmutableSet.of(node3), false, RANGES)));
    }

    /**
     * The job lists the transient replicas among its neighbours only, so it lists none when this node is the transient
     * replica of the range.
     */
    @Test
    public void transientCoordinatorDoesNotCover()
    {
        cfs = createTableWithTransientReplica();
        assertFalse(covers(session(Collections.emptyMap(), ImmutableSet.of(node2, node3), Collections.emptySet(), false, RANGES)));
    }

    /**
     * The keyspace's replication changed from '3/1' to '3' while the job ran: the job still synced its transient
     * replica one way only.
     */
    @Test
    public void transientNeighbourOfJobDoesNotCover()
    {
        assertFalse(cfs.keyspace.getReplicationStrategy().getReplicationFactor().hasTransientReplicas());
        assertEquals("the job has transient replicas",
                     whyNotCovering(session(Collections.emptyMap(), ImmutableSet.of(node2, node3), ImmutableSet.of(node3), false, RANGES)));
    }

    @Test
    public void skippedReplicaDoesNotCover()
    {
        assertEquals("the forced repair left out a replica that was down",
                     whyNotCovering(session(Collections.emptyMap(), ImmutableSet.of(node2, node3), true)));
    }

    @Test
    public void missingReplicaDoesNotCover()
    {
        // as a -hosts, -dc or -local repair leaves one out, without telling
        RepairSession session = session(Collections.emptyMap(), ImmutableSet.of(node2), false);
        assertEquals("the participants " + allEndpoints(session) + " are not known to be the natural replicas of token 100 in the range (0,100]",
                     whyNotCovering(session));
    }

    @Test
    public void participantNotAReplicaDoesNotCover()
    {
        ring.tokenMetadata.updateHostId(UUID.randomUUID(), node4);
        assertFalse(covers(session(Collections.emptyMap(), ImmutableSet.of(node2, node3, node4), false)));
    }

    @Test
    public void pendingReplicaDoesNotCover()
    {
        // node4 bootstraps with a token within the range, so it is pending there but not at the range's upper bound
        ring.startBootstrap("127.0.0.4", UUID.randomUUID(), 50, cfs.keyspace);
        assertEquals("the range (0,100] has a pending replica", whyNotCovering(coveringSession()));
    }

    /**
     * A node that started to bootstrap into the range stopped while the job ran.
     */
    @Test
    public void pendingReplicaAtJobStartDoesNotCover()
    {
        RepairSession session = coveringSession();
        ring.startBootstrap("127.0.0.4", UUID.randomUUID(), 50, cfs.keyspace);
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);

        ring.tokenMetadata.removeBootstrapTokens(Collections.singleton(t(50)));
        ring.calculatePendingRanges(cfs.keyspace);

        assertTrue(covers(session));
        assertEquals("when the job started, the range (0,100] has a pending replica", whyNotCovering(session, ringAtStart));
    }

    @Test
    public void replicaJoinedWithinRangeDoesNotCover()
    {
        // node4 joined with a token within the range since the repair started: it replicates the part of the range up to
        // its token, while the replicas at the range's upper bound are still the participants
        ring.join(node4, UUID.randomUUID(), 50);
        RepairSession session = coveringSession();
        assertEquals("the participants " + allEndpoints(session) + " are not known to be the natural replicas of token 50 in the range (0,100]",
                     whyNotCovering(session));
    }

    @Test
    public void replicaJoinedWithinWrappingRangeDoesNotCover()
    {
        ring.join(node4, UUID.randomUUID(), 300);
        assertFalse(covers(coveringSession(200, 0)));
    }

    /**
     * A node joined and left again while the job ran, as in a bootstrap followed by a decommission: the participants are
     * the natural replicas at the job's start and at its end, but were not in between.
     */
    @Test
    public void ringChangedSinceJobStartDoesNotCover()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);

        UUID hostId4 = UUID.randomUUID();
        ring.announceNormal(node4, hostId4, 50);
        ring.announceLeft(node4, hostId4, 50);

        // the participants are the natural replicas again: a repair started now covers
        assertTrue(covers(coveringSession()));
        assertEquals("a node joined, left or moved, or the location or host id of a node changed, since the repair started",
                     whyNotCovering(session, ringAtStart));
    }

    /**
     * A node moved away and back while the job ran, with this node seeing only its normal state with other tokens each
     * time, as when it misses the moving state in between: StorageService announces no move.
     */
    @Test
    public void movedAndBackSinceJobStartDoesNotCover()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);

        ring.announceNormal(node3, hostId3, 250);
        ring.announceNormal(node3, hostId3, 200);

        // the participants are the natural replicas again: a repair started now covers
        assertTrue(covers(coveringSession()));
        assertEquals("a node joined, left or moved, or the location or host id of a node changed, since the repair started",
                     whyNotCovering(session, ringAtStart));
    }

    /**
     * The keyspace's replication factor was raised and lowered again while the job ran, with no data streamed: a deletion
     * the extra replica alone acknowledged may reach a participant after its validation, repaired by a read.
     */
    @Test
    public void replicationChangedAndBackSinceJobStartDoesNotCover()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);

        schemaChange(alterReplicationFactor(cfs.getKeyspaceName(), 4));
        schemaChange(alterReplicationFactor(cfs.getKeyspaceName(), 3));

        // the participants are the natural replicas again: a repair started now covers
        assertTrue(covers(coveringSession()));
        assertEquals("the replication of the keyspace changed since the repair started", whyNotCovering(session, ringAtStart));
    }

    /**
     * A node joined and left again after the repair started, before the job did: a participant may validate for the job
     * the snapshot it took for an earlier job of the repair, before the node left. The participants are the natural
     * replicas at the job's start and at its end.
     */
    @Test
    public void ringChangedSinceRepairStartBeforeJobStartDoesNotCover()
    {
        RepairSession session = coveringSession();
        UUID hostId4 = UUID.randomUUID();
        ring.announceNormal(node4, hostId4, 50);
        ring.announceLeft(node4, hostId4, 50);

        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);
        assertEquals("a node joined, left or moved, or the location or host id of a node changed, since the repair started",
                     whyNotCovering(session, ringAtStart));
    }

    @Test
    public void parentSessionRemovedDoesNotCover()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);

        ActiveRepairService.instance().removeParentRepairSession(session.state.parentRepairSession);

        assertEquals("the parent session of the repair is no longer registered on this node", whyNotCovering(session, ringAtStart));
    }

    @Test
    public void keyspaceAlteredWithReplicationUnchangedCovers()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);

        schemaChange("ALTER KEYSPACE " + cfs.getKeyspaceName() + " WITH durable_writes = false");

        assertFalse(cfs.keyspace.getMetadata().params.durableWrites);
        assertTrue(covers(session, ringAtStart));
    }

    @Test
    public void keyspaceAlteredWithSameReplicationCovers()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);
        long replicationChanges = cfs.keyspace.getReplicationChanges();

        schemaChange(alterReplicationFactor(cfs.getKeyspaceName(), 3));

        assertEquals(replicationChanges, cfs.keyspace.getReplicationChanges());
        assertTrue(covers(session, ringAtStart));
    }

    /**
     * A node restarted while the job ran, with its tokens unchanged: StorageService applies its normal state again, which
     * bumps the ring version and has the pending ranges calculated again, but changes neither the replicas nor the
     * pending ranges.
     */
    @Test
    public void restartWithTokensUnchangedCovers()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);
        long ringVersion = ring.tokenMetadata.getRingVersion();
        PendingRangeMaps pendingRanges = ring.tokenMetadata.getPendingRanges(cfs.keyspace.getName());

        ring.announceNormal(node3, hostId3, 200);

        assertNotEquals(ringVersion, ring.tokenMetadata.getRingVersion());
        assertNotSame(pendingRanges, ring.tokenMetadata.getPendingRanges(cfs.keyspace.getName()));
        assertTrue(covers(session, ringAtStart));
    }

    @Test
    public void pendingRangesCalculatedAgainCovers()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);
        PendingRangeMaps pendingRanges = ring.tokenMetadata.getPendingRanges(cfs.keyspace.getName());

        ring.calculatePendingRanges(cfs.keyspace);

        assertNotSame(pendingRanges, ring.tokenMetadata.getPendingRanges(cfs.keyspace.getName()));
        assertTrue(covers(session, ringAtStart));
    }

    /**
     * A node started to bootstrap while the job ran with a token that makes it a pending replica of the other ranges of
     * the ring, not of the job's.
     */
    @Test
    public void pendingRangeOutsideJobRangesCovers()
    {
        RepairSession session = coveringSession(150, 200);
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);

        ring.startBootstrap("127.0.0.4", UUID.randomUUID(), 150, cfs.keyspace);

        assertFalse(ring.tokenMetadata.getPendingRanges(cfs.keyspace.getName()).pendingEndpointsFor(t(50)).isEmpty());
        assertTrue(covers(session, ringAtStart));
    }

    /**
     * A node started to bootstrap into the range and stopped while the job ran. The participants were its natural
     * replicas throughout: they received every write the pending replica did, and nothing was streamed to them.
     */
    @Test
    public void pendingRangesChangedAndBackSinceJobStartCovers()
    {
        RepairSession session = coveringSession();
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);
        long ringVersion = ring.tokenMetadata.getRingVersion();

        ring.startBootstrap("127.0.0.4", UUID.randomUUID(), 50, cfs.keyspace);
        ring.tokenMetadata.removeBootstrapTokens(Collections.singleton(t(50)));
        ring.calculatePendingRanges(cfs.keyspace);
        assertEquals(ringVersion, ring.tokenMetadata.getRingVersion());

        assertTrue(covers(session, ringAtStart));
    }

    @Test
    public void flagOffAtJobStartDoesNotCover()
    {
        RepairSession session = coveringSession();
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);
        PurgeCoverageRecorder.RingAtStart ringAtStart = ringAtStart(session);
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(true);

        assertNull(whyNotCovering(session, ringAtStart));
    }

    @Test
    public void optionOffSendsNothing()
    {
        cfs = createTable(false);
        assertRoundEndsWithNothingSent(coveringSession());
    }

    @Test
    public void flagOffSendsNothing()
    {
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);
        assertRoundEndsWithNothingSent(coveringSession());
    }

    @Test
    public void notCoveringSendsNothing()
    {
        assertRoundEndsWithNothingSent(session(Collections.singletonMap(RepairOption.PREVIEW, "ALL")));
    }

    private void assertRoundEndsWithNothingSent(RepairSession session)
    {
        CapturingMessaging messaging = new CapturingMessaging();
        Future<Boolean> recorded = record(messaging, session, desc(session));
        assertTrue(recorded.isDone());
        assertFalse(recorded.getNow());
        assertEquals(Collections.emptyList(), messaging.sent);
    }

    @Test
    public void recordsEarliestTimeLessMarginWithEveryParticipant() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(REPAIR_PURGE_COVERAGE_MARGIN_SECONDS, 10))
        {
            RepairSession session = coveringSession();
            RepairJobDesc desc = desc(session);
            CapturingMessaging messaging = new CapturingMessaging();
            Future<Boolean> recorded = record(messaging, session, desc);

            // this node is asked like the others, with the job as its validation requests carried it
            List<Sent> asks = messaging.sent(PURGE_COVERAGE_REQ, 3);
            assertEquals(ImmutableSet.of(local, node2, node3), destinations(asks));
            for (Sent ask : asks)
                assertSame(desc, ((PurgeCoverageRequest) ask.message.payload).desc);

            Map<InetAddressAndPort, Long> dataFixedAtSec = ImmutableMap.of(local, 3000L, node2, 2000L, node3, 2500L);
            for (Sent ask : asks)
                ask.respond(new PurgeCoverageResponse(true, dataFixedAtSec.get(ask.to)));

            List<Sent> records = messaging.sent(PURGE_COVERAGE_RECORD_REQ, 3);
            assertEquals(ImmutableSet.of(local, node2, node3), destinations(records));
            PurgeCoverageRecord expected = new PurgeCoverageRecord(desc, 2000 - 10, ImmutableSet.of(hostId1, hostId2, hostId3));
            for (Sent record : records)
            {
                assertEquals(expected, record.message.payload);
                assertSame(desc, ((PurgeCoverageRecord) record.message.payload).desc);
            }

            // the job completes only once every participant has the record, before its session is cleaned up
            records.get(0).respond(NoPayload.noPayload);
            records.get(1).respond(NoPayload.noPayload);
            assertFalse(recorded.isDone());
            records.get(2).respond(NoPayload.noPayload);
            assertTrue(recorded.get(10, TimeUnit.SECONDS));
            assertEquals(6, messaging.sent.size());
        }
    }

    @Test
    public void negativeMarginCountsAsNone() throws Exception
    {
        // a time later than its own validation tells is one every participant refuses to record
        try (WithProperties properties = new WithProperties().set(REPAIR_PURGE_COVERAGE_MARGIN_SECONDS, -10))
        {
            RepairSession session = coveringSession();
            CapturingMessaging messaging = new CapturingMessaging();
            record(messaging, session, desc(session));

            for (Sent ask : messaging.sent(PURGE_COVERAGE_REQ, 3))
                ask.respond(new PurgeCoverageResponse(true, 2000));
            for (Sent record : messaging.sent(PURGE_COVERAGE_RECORD_REQ, 3))
                assertEquals(2000, ((PurgeCoverageRecord) record.message.payload).repairedBeforeSec);
        }
    }

    @Test
    public void participantWithoutRuleAppliedMeansNoRecord() throws Exception
    {
        RepairSession session = coveringSession();
        CapturingMessaging messaging = new CapturingMessaging();
        Future<Boolean> recorded = record(messaging, session, desc(session));

        List<Sent> asks = messaging.sent(PURGE_COVERAGE_REQ, 3);
        asks.get(0).respond(new PurgeCoverageResponse(true, 2000));
        asks.get(1).respond(PurgeCoverageResponse.NOT_APPLIED);
        asks.get(2).respond(new PurgeCoverageResponse(true, 2000));

        assertFalse(recorded.get(10, TimeUnit.SECONDS));
        assertEquals(3, messaging.sent.size());
    }

    @Test
    public void failedAskEndsRoundAtOnce() throws Exception
    {
        RepairSession session = coveringSession();
        CapturingMessaging messaging = new CapturingMessaging();
        Future<Boolean> recorded = record(messaging, session, desc(session));

        List<Sent> asks = messaging.sent(PURGE_COVERAGE_REQ, 3);
        asks.get(0).respond(new PurgeCoverageResponse(true, 2000));
        // the others have not answered: the round does not wait for them
        asks.get(1).fail(RequestFailureReason.UNKNOWN);

        assertFalse(recorded.get(10, TimeUnit.SECONDS));
        asks.get(2).respond(new PurgeCoverageResponse(true, 2000));
        assertEquals(3, messaging.sent.size());
    }

    /**
     * A response the round does not wait for, as a second one from a participant, fails the round rather than leaving
     * it, and so the job, waiting: the repair records nothing.
     */
    @Test
    public void unexpectedResponseFailsRound() throws Exception
    {
        RepairSession session = coveringSession();
        CapturingMessaging messaging = new CapturingMessaging();
        Future<Boolean> recorded = record(messaging, session, desc(session));

        List<Sent> asks = messaging.sent(PURGE_COVERAGE_REQ, 3);
        asks.get(0).respond(new PurgeCoverageResponse(true, 2000));
        asks.get(0).respond(new PurgeCoverageResponse(true, 2000));

        assertFalse(recorded.get(10, TimeUnit.SECONDS));
        asks.get(1).respond(new PurgeCoverageResponse(true, 2000));
        asks.get(2).respond(new PurgeCoverageResponse(true, 2000));
        assertEquals(3, messaging.sent.size());
    }

    /**
     * Each table a participant did not validate with the rule applied is logged, however many are at once.
     */
    @Test
    public void ruleNotAppliedIsLoggedForEachTable() throws Throwable
    {
        List<ColumnFamilyStore> tables = ImmutableList.of(cfs, createTable(true));
        withLogAppender(PurgeCoverageRecorder.class, logs -> {
            for (ColumnFamilyStore table : tables)
            {
                cfs = table;
                RepairSession session = coveringSession();
                CapturingMessaging messaging = new CapturingMessaging();
                Future<Boolean> recorded = record(messaging, session, desc(session));
                List<Sent> asks = messaging.sent(PURGE_COVERAGE_REQ, 3);
                asks.get(0).respond(new PurgeCoverageResponse(true, 2000));
                asks.get(1).respond(PurgeCoverageResponse.NOT_APPLIED);
                asks.get(2).respond(new PurgeCoverageResponse(true, 2000));
                assertFalse(recorded.get(10, TimeUnit.SECONDS));
            }

            List<ILoggingEvent> notRecorded = logged(logs, "did not validate it with the repair purge rule applied, has " +
                                                           "repair_covered_tombstone_purge_enabled off, no longer has the " +
                                                           "table, or no longer knows the repair");
            assertEquals(notRecorded.toString(), tables.size(), notRecorded.size());
            for (int i = 0; i < tables.size(); i++)
            {
                String message = notRecorded.get(i).getFormattedMessage();
                assertEquals(message, Level.INFO, notRecorded.get(i).getLevel());
                assertTrue(message, message.contains(tables.get(i).getKeyspaceName() + '.' + tables.get(i).getTableName() + ':'));
            }
        });
    }

    @Test
    public void failedRoundIsLoggedAsWarningWithItsCause() throws Throwable
    {
        withLogAppender(PurgeCoverageRecorder.class, logs -> {
            RepairSession session = coveringSession();
            CapturingMessaging messaging = new CapturingMessaging();
            Future<Boolean> recorded = record(messaging, session, desc(session));
            messaging.sent(PURGE_COVERAGE_REQ, 3).get(1).fail(RequestFailureReason.UNKNOWN);
            assertFalse(recorded.get(10, TimeUnit.SECONDS));

            List<ILoggingEvent> failed = logged(logs, "Not recording the purge coverage of " + cfs.getKeyspaceName() + '.' +
                                                      cfs.getTableName() + ": the purge coverage round failed");
            assertEquals(failed.toString(), 1, failed.size());
            assertEquals(Level.WARN, failed.get(0).getLevel());
            assertNotNull(failed.get(0).getThrowableProxy());
        });
    }

    /**
     * The first job of the table in the repair whose round failed is logged, whatever an earlier job of the table logged
     * at INFO.
     */
    @Test
    public void failedRoundIsLoggedAfterReasonForSameTableAndRepair() throws Throwable
    {
        withLogAppender(PurgeCoverageRecorder.class, logs -> {
            RepairSession session = coveringSession();
            CapturingMessaging messaging = new CapturingMessaging();
            Future<Boolean> recorded = record(messaging, session, desc(session));
            List<Sent> asks = messaging.sent(PURGE_COVERAGE_REQ, 3);
            asks.get(0).respond(new PurgeCoverageResponse(true, 2000));
            asks.get(1).respond(PurgeCoverageResponse.NOT_APPLIED);
            asks.get(2).respond(new PurgeCoverageResponse(true, 2000));
            assertFalse(recorded.get(10, TimeUnit.SECONDS));

            for (int job = 0; job < 2; job++)
            {
                messaging = new CapturingMessaging();
                recorded = record(messaging, session, desc(session));
                messaging.sent(PURGE_COVERAGE_REQ, 3).get(1).fail(RequestFailureReason.UNKNOWN);
                assertFalse(recorded.get(10, TimeUnit.SECONDS));
            }

            String table = cfs.getKeyspaceName() + '.' + cfs.getTableName();
            List<ILoggingEvent> notRecorded = logged(logs, "Not recording the purge coverage of " + table);
            assertEquals(notRecorded.toString(), 2, notRecorded.size());
            assertEquals(Level.INFO, notRecorded.get(0).getLevel());
            assertTrue(notRecorded.get(0).getFormattedMessage(),
                       notRecorded.get(0).getFormattedMessage().contains("did not validate it with the repair purge rule applied"));
            assertEquals(Level.WARN, notRecorded.get(1).getLevel());
            assertTrue(notRecorded.get(1).getFormattedMessage(),
                       notRecorded.get(1).getFormattedMessage().contains(table + ": the purge coverage round failed"));
            assertNotNull(notRecorded.get(1).getThrowableProxy());
        });
    }

    /**
     * A repair has a job of each table for each set of replicas: why a job does not record is logged for the first of
     * them only, as the repair's parent session tells, or for every one if the parent session is gone.
     */
    @Test
    public void notCoveringIsLoggedForFirstJobOfTableInRepair() throws Throwable
    {
        withLogAppender(PurgeCoverageRecorder.class, logs -> {
            RepairSession session = session(Collections.singletonMap(RepairOption.PREVIEW, "ALL"));
            assertRoundEndsWithNothingSent(session);
            assertRoundEndsWithNothingSent(session);
            List<ILoggingEvent> notRecorded = logged(logs, "Not recording the purge coverage of");
            assertEquals(notRecorded.toString(), 1, notRecorded.size());
            assertTrue(notRecorded.get(0).getFormattedMessage(),
                       notRecorded.get(0).getFormattedMessage().endsWith("(logged for the first such job of the table in repair #" +
                                                                         session.state.parentRepairSession + ')'));

            ActiveRepairService.instance().removeParentRepairSession(session.state.parentRepairSession);
            assertRoundEndsWithNothingSent(session);
            assertRoundEndsWithNothingSent(session);
            notRecorded = logged(logs, "Not recording the purge coverage of");
            assertEquals(notRecorded.toString(), 3, notRecorded.size());
            for (ILoggingEvent event : notRecorded.subList(1, 3))
                assertTrue(event.getFormattedMessage(), event.getFormattedMessage().endsWith(": a preview repair syncs no data"));
        });
    }

    private static List<ILoggingEvent> logged(ListAppender<ILoggingEvent> logs, String text)
    {
        List<ILoggingEvent> events = new ArrayList<>();
        for (ILoggingEvent event : logs.list)
        {
            if (event.getFormattedMessage().contains(text))
                events.add(event);
        }
        return events;
    }

    @Test
    public void failedRecordStillEndsRound() throws Exception
    {
        RepairSession session = coveringSession();
        CapturingMessaging messaging = new CapturingMessaging();
        Future<Boolean> recorded = record(messaging, session, desc(session));

        for (Sent ask : messaging.sent(PURGE_COVERAGE_REQ, 3))
            ask.respond(new PurgeCoverageResponse(true, 2000));
        List<Sent> records = messaging.sent(PURGE_COVERAGE_RECORD_REQ, 3);
        records.get(0).respond(NoPayload.noPayload);
        records.get(1).fail(RequestFailureReason.TIMEOUT);

        // a record was sent, whether or not every participant has it
        assertTrue(recorded.get(10, TimeUnit.SECONDS));
    }

    @Test
    public void askTimedOutIsRetried() throws Exception
    {
        try (AutoCloseable retries = retriedTwice())
        {
            RepairSession session = coveringSession();
            CapturingMessaging messaging = new CapturingMessaging();
            Future<Boolean> recorded = record(messaging, session, desc(session));

            List<Sent> asks = messaging.sent(PURGE_COVERAGE_REQ, 3);
            asks.get(0).respond(new PurgeCoverageResponse(true, 2000));
            asks.get(1).fail(RequestFailureReason.TIMEOUT);
            asks.get(2).respond(new PurgeCoverageResponse(true, 2000));

            // the participant is asked again, with a request of its own
            Sent retried = messaging.sent(PURGE_COVERAGE_REQ, 4).get(3);
            assertEquals(asks.get(1).to, retried.to);
            assertNotEquals(asks.get(1).message.id(), retried.message.id());
            assertFalse(recorded.isDone());
            retried.respond(new PurgeCoverageResponse(true, 2000));

            for (Sent record : messaging.sent(PURGE_COVERAGE_RECORD_REQ, 3))
                record.respond(NoPayload.noPayload);
            assertTrue(recorded.get(10, TimeUnit.SECONDS));
            assertEquals(7, messaging.sent.size());
        }
    }

    @Test
    public void recordTimedOutIsRetried() throws Exception
    {
        try (AutoCloseable retries = retriedTwice())
        {
            RepairSession session = coveringSession();
            CapturingMessaging messaging = new CapturingMessaging();
            Future<Boolean> recorded = record(messaging, session, desc(session));

            for (Sent ask : messaging.sent(PURGE_COVERAGE_REQ, 3))
                ask.respond(new PurgeCoverageResponse(true, 2000));
            List<Sent> records = messaging.sent(PURGE_COVERAGE_RECORD_REQ, 3);
            records.get(0).respond(NoPayload.noPayload);
            records.get(1).fail(RequestFailureReason.TIMEOUT);
            records.get(2).respond(NoPayload.noPayload);

            // the participant is sent the same record again
            Sent retried = messaging.sent(PURGE_COVERAGE_RECORD_REQ, 4).get(3);
            assertEquals(records.get(1).to, retried.to);
            assertSame(records.get(1).message.payload, retried.message.payload);
            assertFalse(recorded.isDone());
            retried.respond(NoPayload.noPayload);

            assertTrue(recorded.get(10, TimeUnit.SECONDS));
            assertEquals(7, messaging.sent.size());
        }
    }

    /**
     * A participant that answers no attempt of the ask ends the round once its last attempt has timed out.
     */
    @Test
    public void askNeverAnsweredEndsRoundAfterRetries() throws Exception
    {
        try (AutoCloseable retries = retriedTwice())
        {
            RepairSession session = coveringSession();
            CapturingMessaging messaging = new CapturingMessaging();
            Future<Boolean> recorded = record(messaging, session, desc(session));

            List<Sent> asks = messaging.sent(PURGE_COVERAGE_REQ, 3);
            asks.get(0).respond(new PurgeCoverageResponse(true, 2000));
            asks.get(2).respond(new PurgeCoverageResponse(true, 2000));
            Sent ask = asks.get(1);
            for (int sent = 4; sent <= 5; sent++)
            {
                ask.fail(RequestFailureReason.TIMEOUT);
                ask = messaging.sent(PURGE_COVERAGE_REQ, sent).get(sent - 1);
                assertEquals(asks.get(1).to, ask.to);
                assertFalse(recorded.isDone());
            }
            ask.fail(RequestFailureReason.TIMEOUT);

            assertFalse(recorded.get(10, TimeUnit.SECONDS));
            assertEquals(5, messaging.sent.size());
        }
    }

    /**
     * Has the repair messages retried twice, as on a node configured so, to every participant: one whose version is not
     * known, as here, is retried only if told so.
     */
    private static AutoCloseable retriedTwice()
    {
        RetrySpec retrySpec = DatabaseDescriptor.getRepairRetrySpec();
        RetrySpec.MaxAttempt maxAttemptsBefore = retrySpec.maxAttempts;
        retrySpec.maxAttempts = new RetrySpec.MaxAttempt(2);
        WithProperties properties = new WithProperties().set(REPAIR_ALWAYS_CONSIDER_TIMEOUTS_SUPPORTED, true);
        return () -> {
            properties.close();
            retrySpec.maxAttempts = maxAttemptsBefore;
        };
    }

    private Future<Boolean> record(CapturingMessaging messaging, RepairSession session, RepairJobDesc desc)
    {
        SharedContext ctx = SharedContext.Global.instance.withMessaging(messaging);
        return PurgeCoverageRecorder.record(ctx, session, desc, cfs, allEndpoints(session), ringAtStart(session));
    }

    private static Set<InetAddressAndPort> destinations(List<Sent> sent)
    {
        Set<InetAddressAndPort> destinations = new HashSet<>();
        for (Sent s : sent)
            destinations.add(s.to);
        return destinations;
    }

    private static final class Sent
    {
        final Message<?> message;
        final InetAddressAndPort to;
        final RequestCallback<Object> callback;

        @SuppressWarnings("unchecked")
        Sent(Message<?> message, InetAddressAndPort to, RequestCallback<?> callback)
        {
            this.message = message;
            this.to = to;
            this.callback = (RequestCallback<Object>) callback;
        }

        void respond(Object payload)
        {
            callback.onResponse(Message.builder(message.verb().responseVerb, payload).from(to).withId(message.id()).build());
        }

        void fail(RequestFailureReason reason)
        {
            assertTrue(callback.invokeOnFailure());
            callback.onFailure(to, reason);
        }
    }

    /**
     * Keeps what is sent, with its callback, for the test to answer; sends nothing.
     */
    private static final class CapturingMessaging implements MessageDelivery
    {
        final List<Sent> sent = new CopyOnWriteArrayList<>();

        /**
         * @return what was sent with the verb, once there are that many: the round sends some of it from the session's
         * executor
         */
        List<Sent> sent(Verb verb, int count)
        {
            Util.spinAssertEquals(count, () -> withVerb(verb).size(), 10);
            return withVerb(verb);
        }

        private List<Sent> withVerb(Verb verb)
        {
            List<Sent> withVerb = new ArrayList<>();
            for (Sent s : sent)
                if (s.message.verb() == verb)
                    withVerb.add(s);
            return withVerb;
        }

        @Override
        public <REQ> void send(Message<REQ> message, InetAddressAndPort to)
        {
            sent.add(new Sent(message, to, null));
        }

        @Override
        public <REQ, RSP> void sendWithCallback(Message<REQ> message, InetAddressAndPort to, RequestCallback<RSP> cb)
        {
            sent.add(new Sent(message, to, cb));
        }

        @Override
        public <REQ, RSP> void sendWithCallback(Message<REQ> message, InetAddressAndPort to, RequestCallback<RSP> cb, ConnectionType specifyConnection)
        {
            sent.add(new Sent(message, to, cb));
        }

        @Override
        public <REQ, RSP> Future<Message<RSP>> sendWithResult(Message<REQ> message, InetAddressAndPort to)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public <V> void respond(V response, Message<?> message)
        {
            throw new UnsupportedOperationException();
        }
    }
}
