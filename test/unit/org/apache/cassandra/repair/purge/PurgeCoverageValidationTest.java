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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import com.google.common.collect.ImmutableMap;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExternalResource;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.repair.CassandraTableRepairManager;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.RepairMessageVerbHandler;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.repair.TableRepairManager;
import org.apache.cassandra.repair.ValidationManager;
import org.apache.cassandra.repair.Validator;
import org.apache.cassandra.repair.messages.PrepareMessage;
import org.apache.cassandra.repair.messages.RepairMessage;
import org.apache.cassandra.repair.messages.SnapshotMessage;
import org.apache.cassandra.repair.state.ValidationState;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Refs;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.alterReplicationFactor;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.compaction;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.flagOn;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.fromThisNode;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.fullRing;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * The time a participant's validation of a repair job tells for its purge coverage, from the repair snapshot or from
 * the flush before it validates, and how the parent repair session keeps that time, by job, and the snapshot's, by
 * table. Drives prepare and snapshot through the verb handler, as the coordinator's messages would, then the
 * validation, and looks the time up with the job as a later request would carry it.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = {
@BMRule(name = "hold a flush of the hooked table before it writes the memtable",
        targetClass = "org.apache.cassandra.db.ColumnFamilyStore$Flush",
        targetMethod = "flushMemtable",
        targetLocation = "AT ENTRY",
        condition = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.isHooked($1)",
        action = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.holdFlush($2)"),
@BMRule(name = "fail the held flush once released, if asked to",
        targetClass = "org.apache.cassandra.db.memtable.Flushing",
        targetMethod = "flushRunnables(org.apache.cassandra.db.ColumnFamilyStore, org.apache.cassandra.db.memtable.Memtable, org.apache.cassandra.db.lifecycle.LifecycleTransaction)",
        targetLocation = "AT ENTRY",
        condition = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.failsFlushOf($2)",
        action = "throw new java.lang.RuntimeException(\"injected flush failure\")"),
@BMRule(name = "note a wait for the hooked table's flushes",
        targetClass = "org.apache.cassandra.db.ColumnFamilyStore",
        targetMethod = "forceBlockingFlush",
        targetLocation = "AT ENTRY",
        condition = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.isHooked($0)",
        action = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.flushWaitedFor()"),
@BMRule(name = "start a newer flush as the wait for the hooked table's flushes ends, if asked to",
        targetClass = "org.apache.cassandra.db.ColumnFamilyStore",
        targetMethod = "forceBlockingFlush",
        targetLocation = "AT EXIT",
        condition = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.isHooked($0)",
        action = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.startNewerFlush(\"flush wait\")"),
@BMRule(name = "start a newer flush as the repair snapshot of the hooked table is taken, if asked to",
        targetClass = "org.apache.cassandra.db.repair.CassandraTableRepairManager",
        targetMethod = "snapshot",
        targetLocation = "AT ENTRY",
        condition = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.isHooked($0.cfs)",
        action = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.startNewerFlush(\"snapshot\")"),
@BMRule(name = "start a newer flush as the validation selects the hooked table's sstables, if asked to",
        targetClass = "org.apache.cassandra.db.repair.CassandraValidationIterator",
        targetMethod = "getSSTablesToValidate",
        targetLocation = "AT ENTRY",
        condition = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.isHooked($1)",
        action = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.startNewerFlush(\"sstable selection\")")
})
public class PurgeCoverageValidationTest extends CQLTester
{
    private static final Collection<Range<Token>> RANGES = Collections.singletonList(fullRing());

    // what the clocks return, far from the real time, so that a value shows which read it came from
    private static final long SNAPSHOT_CLOCK_MS = 1_500_000_000_000L;
    private static final long VALIDATION_CLOCK_MS = 1_600_000_000_000L;
    private static final long LATER_CLOCK_MS = 1_700_000_000_000L;

    // the hooks the Byteman rules call act on this table only
    private static volatile ColumnFamilyStore hookedTable;
    private static volatile CountDownLatch flushHeld;
    private static volatile CountDownLatch releaseFlush;
    private static volatile Memtable heldMemtable;
    private static volatile boolean failHeldFlush;
    private static volatile CountDownLatch flushWaited;
    private static volatile String startNewerFlushAt;
    private static volatile Future<?> newerFlush;
    private static volatile ActiveRepairService.ParentRepairSession lateSession;

    @Rule
    public final ExternalResource flag = flagOn();

    private final List<TimeUUID> parentSessions = new ArrayList<>();

    /**
     * At replication factor 2 the rule applies; on the empty ring these tests run on, this node covers nothing.
     */
    @Before
    public void replicateAtTwoAndDropOutgoingMessages()
    {
        schemaChange(alterReplicationFactor(KEYSPACE, 2));
        // the coordinator is this node, which has nothing to do with the acks and trees
        MessagingService.instance().outboundSink.add((message, to) -> false);
    }

    @After
    public void removeParentSessionsAndRestore()
    {
        hookedTable = null;
        if (releaseFlush != null)
            releaseFlush.countDown();
        flushHeld = null;
        releaseFlush = null;
        heldMemtable = null;
        failHeldFlush = false;
        flushWaited = null;
        startNewerFlushAt = null;
        newerFlush = null;
        lateSession = null;
        parentSessions.forEach(ActiveRepairService.instance()::removeParentRepairSession);
        MessagingService.instance().outboundSink.clear();
    }

    private ColumnFamilyStore createTable(boolean onlyPurgeRepairCovered) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0 AND " +
                    compaction(onlyPurgeRepairCovered));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        execute("DELETE FROM %s WHERE k = 1");
        return cfs;
    }

    /**
     * A context whose clock returns the given time, and whose validations read that clock.
     */
    private static SharedContext withClock(LongSupplier currentTimeMillis)
    {
        Clock clock = new Clock()
        {
            @Override
            public long nanoTime()
            {
                return Clock.Global.nanoTime();
            }

            @Override
            public long currentTimeMillis()
            {
                return currentTimeMillis.getAsLong();
            }
        };
        return new SharedContext.ForwardingSharedContext(SharedContext.Global.instance)
        {
            @Override
            public Clock clock()
            {
                return clock;
            }

            @Override
            public TableRepairManager repairManager(ColumnFamilyStore store)
            {
                return new CassandraTableRepairManager(store, this);
            }
        };
    }

    private static SharedContext withClock(long currentTimeMillis)
    {
        return withClock(() -> currentTimeMillis);
    }

    public static boolean isHooked(ColumnFamilyStore cfs)
    {
        return cfs == hookedTable;
    }

    /**
     * Stops the first flush after {@link #flushHeld} is set until the test releases it.
     */
    public static void holdFlush(Memtable memtable) throws InterruptedException
    {
        CountDownLatch held = flushHeld;
        if (held == null || held.getCount() == 0)
            return;
        heldMemtable = memtable;
        held.countDown();
        releaseFlush.await(1, TimeUnit.MINUTES);
    }

    public static boolean failsFlushOf(Memtable memtable)
    {
        return failHeldFlush && memtable == heldMemtable;
    }

    public static void flushWaitedFor()
    {
        CountDownLatch waited = flushWaited;
        if (waited != null)
            waited.countDown();
    }

    /**
     * At the point the test asked for, writes to the hooked table and holds the flush of the memtable that takes the
     * write.
     */
    public static void startNewerFlush(String point) throws InterruptedException
    {
        if (!point.equals(startNewerFlushAt))
            return;
        startNewerFlushAt = null;
        releaseFlush = new CountDownLatch(1);
        flushHeld = new CountDownLatch(1);
        QueryProcessor.executeInternal(String.format("INSERT INTO %s.%s (k, c, v) VALUES (2, 1, 1)",
                                                     hookedTable.getKeyspaceName(), hookedTable.getTableName()));
        newerFlush = hookedTable.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertTrue(flushHeld.await(1, TimeUnit.MINUTES));
    }

    /**
     * Runs the action on another thread while the flush of the memtable holding the table's deletion is in flight. The
     * flush is released once the action waits for the table's flushes, or has finished without, and then fails if
     * asked to.
     */
    private static <T> T whileFlushInFlight(ColumnFamilyStore cfs, boolean failFlush, Callable<T> action) throws Exception
    {
        return whileFlushInFlight(cfs, failFlush, () -> {}, action);
    }

    /**
     * As {@link #whileFlushInFlight(ColumnFamilyStore, boolean, Callable)}, running {@code beforeRelease} once the action
     * waits for the flush or has finished.
     */
    private static <T> T whileFlushInFlight(ColumnFamilyStore cfs, boolean failFlush, Runnable beforeRelease, Callable<T> action) throws Exception
    {
        releaseFlush = new CountDownLatch(1);
        flushHeld = new CountDownLatch(1);
        flushWaited = new CountDownLatch(1);
        failHeldFlush = failFlush;
        hookedTable = cfs;
        ExecutorService actionThread = Executors.newSingleThreadExecutor();
        try
        {
            Future<?> flush = cfs.forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            assertTrue(flushHeld.await(1, TimeUnit.MINUTES));
            assertTrue(cfs.getTracker().getView().getCurrentMemtable().isClean());

            Future<T> result = actionThread.submit(action);
            await().atMost(1, TimeUnit.MINUTES).until(() -> result.isDone() || flushWaited.getCount() == 0);
            beforeRelease.run();
            releaseFlush.countDown();
            T value = result.get(1, TimeUnit.MINUTES);
            try
            {
                flush.get(1, TimeUnit.MINUTES);
                assertFalse(failFlush);
            }
            catch (ExecutionException e)
            {
                assertTrue(failFlush);
            }
            return value;
        }
        finally
        {
            releaseFlush.countDown();
            actionThread.shutdownNow();
        }
    }

    public static void keepSnapshotTimeLate()
    {
        lateSession.setSnapshotDataFixedAtSec(hookedTable.metadata.id, SNAPSHOT_CLOCK_MS / 1000);
    }

    private static void send(SharedContext ctx, Verb verb, RepairMessage payload)
    {
        new RepairMessageVerbHandler(ctx).doVerb(fromThisNode(verb, payload));
    }

    private TimeUUID prepare(boolean isGlobal, boolean isIncremental, PreviewKind previewKind, ColumnFamilyStore... tables)
    {
        TimeUUID parentId = nextTimeUUID();
        List<TableId> tableIds = new ArrayList<>();
        for (ColumnFamilyStore cfs : tables)
            tableIds.add(cfs.metadata.id);
        long repairedAt = isIncremental ? Clock.Global.currentTimeMillis() : ActiveRepairService.UNREPAIRED_SSTABLE;
        send(SharedContext.Global.instance, Verb.PREPARE_MSG,
             new PrepareMessage(parentId, tableIds, RANGES, isIncremental, repairedAt, isGlobal, previewKind));
        parentSessions.add(parentId);
        return parentId;
    }

    private TimeUUID prepareFullRepair(ColumnFamilyStore... tables)
    {
        return prepare(true, false, PreviewKind.NONE, tables);
    }

    private void snapshot(SharedContext ctx, ColumnFamilyStore cfs, TimeUUID parentId, Collection<Range<Token>> ranges)
    {
        RepairJobDesc desc = new RepairJobDesc(parentId, nextTimeUUID(), cfs.getKeyspaceName(), cfs.getTableName(), ranges);
        send(ctx, Verb.SNAPSHOT_MSG, new SnapshotMessage(desc));
    }

    private static RepairJobDesc asReceived(RepairJobDesc desc) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            RepairJobDesc.serializer.serialize(desc, out, MessagingService.current_version);
            return RepairJobDesc.serializer.deserialize(new DataInputBuffer(out.buffer(), false), MessagingService.current_version);
        }
    }

    /**
     * Validates one job of the parent session and returns the time this node then tells for it.
     */
    private static Long validate(SharedContext ctx, ColumnFamilyStore cfs, TimeUUID parentId, TimeUUID sessionId,
                                 boolean isIncremental, PreviewKind previewKind) throws Exception
    {
        RepairJobDesc desc = new RepairJobDesc(parentId, sessionId, cfs.getKeyspaceName(), cfs.getTableName(), RANGES);
        Validator validator = new Validator(ctx, new ValidationState(Clock.Global.clock(), desc, FBUtilities.getBroadcastAddressAndPort()),
                                            FBUtilities.nowInSeconds(), isIncremental, previewKind);
        ValidationManager.doValidation(cfs, validator);
        return ActiveRepairService.instance().getPurgeCoverage(asReceived(desc));
    }

    private static Long validate(SharedContext ctx, ColumnFamilyStore cfs, TimeUUID parentId) throws Exception
    {
        return validate(ctx, cfs, parentId, nextTimeUUID(), false, PreviewKind.NONE);
    }

    private static Long validate(ColumnFamilyStore cfs, TimeUUID parentId) throws Exception
    {
        return validate(withClock(VALIDATION_CLOCK_MS), cfs, parentId);
    }

    private static RepairJobDesc desc(TimeUUID parentId)
    {
        return new RepairJobDesc(parentId, nextTimeUUID(), "ks", "tbl", RANGES);
    }

    @Test
    public void getUnknownIsNull() throws Throwable
    {
        TimeUUID parentId = prepareFullRepair(createTable(true));

        assertNull(ActiveRepairService.instance().getParentRepairSession(parentId).getPurgeCoverage(desc(parentId)));
    }

    @Test
    public void recordThenGet() throws Throwable
    {
        TimeUUID parentId = prepareFullRepair(createTable(true));
        ActiveRepairService.ParentRepairSession prs = ActiveRepairService.instance().getParentRepairSession(parentId);
        RepairJobDesc desc = desc(parentId);

        prs.recordPurgeCoverage(desc, 1000);

        assertEquals(Long.valueOf(1000), prs.getPurgeCoverage(asReceived(desc)));
    }

    @Test
    public void removingParentSessionClearsPurgeCoverageOfAllItsJobsOnly() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepareFullRepair(cfs);
        RepairJobDesc first = desc(parentId);
        RepairJobDesc second = desc(parentId);
        RepairJobDesc otherParent = desc(prepareFullRepair(cfs));
        ActiveRepairService.instance().recordPurgeCoverage(first, 1000);
        ActiveRepairService.instance().recordPurgeCoverage(second, 1000);
        ActiveRepairService.instance().recordPurgeCoverage(otherParent, 1000);
        assertNotNull(ActiveRepairService.instance().getPurgeCoverage(first));
        assertNotNull(ActiveRepairService.instance().getPurgeCoverage(second));

        ActiveRepairService.instance().removeParentRepairSession(parentId);

        assertNull(ActiveRepairService.instance().getPurgeCoverage(first));
        assertNull(ActiveRepairService.instance().getPurgeCoverage(second));
        assertNotNull(ActiveRepairService.instance().getPurgeCoverage(otherParent));
    }

    @Test
    public void flushValidationRecordsTimeBeforeFlush() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepareFullRepair(cfs);
        SharedContext ctx = withClock(() -> cfs.getLiveSSTables().isEmpty() ? VALIDATION_CLOCK_MS : LATER_CLOCK_MS);

        Long dataFixedAtSec = validate(ctx, cfs, parentId);

        assertEquals(1, cfs.getLiveSSTables().size());
        assertEquals(Long.valueOf(VALIDATION_CLOCK_MS / 1000), dataFixedAtSec);
    }

    @Test
    public void globalSnapshotValidationRecordsTimeBeforeSnapshot() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        Util.flush(cfs);
        TimeUUID parentId = prepareFullRepair(cfs);
        snapshot(withClock(() -> cfs.snapshotExists(parentId.toString()) ? LATER_CLOCK_MS : SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);
        assertTrue(cfs.snapshotExists(parentId.toString()));

        // a later session of the parent validates from the same snapshot
        assertEquals(Long.valueOf(SNAPSHOT_CLOCK_MS / 1000), validate(cfs, parentId));
        assertEquals(Long.valueOf(SNAPSHOT_CLOCK_MS / 1000), validate(cfs, parentId));
    }

    /**
     * A parent session takes one snapshot, of the table of the first snapshot request.
     */
    @Test
    public void tableWithoutSnapshotRecordsTimeBeforeFlush() throws Throwable
    {
        ColumnFamilyStore snapshotted = createTable(true);
        ColumnFamilyStore other = createTable(true);
        TimeUUID parentId = prepareFullRepair(snapshotted, other);
        snapshot(withClock(SNAPSHOT_CLOCK_MS), snapshotted, parentId, RANGES);
        snapshot(withClock(SNAPSHOT_CLOCK_MS), other, parentId, RANGES);
        assertTrue(snapshotted.snapshotExists(parentId.toString()));
        assertFalse(other.snapshotExists(parentId.toString()));

        assertEquals(Long.valueOf(SNAPSHOT_CLOCK_MS / 1000), validate(snapshotted, parentId));
        assertEquals(Long.valueOf(VALIDATION_CLOCK_MS / 1000), validate(other, parentId));
    }

    @Test
    public void snapshotTimeOfOneTableIsNotTakenForAnother() throws Throwable
    {
        ColumnFamilyStore snapshotted = createTable(true);
        ColumnFamilyStore other = createTable(true);
        TimeUUID parentId = prepareFullRepair(snapshotted, other);
        snapshot(withClock(SNAPSHOT_CLOCK_MS), snapshotted, parentId, RANGES);
        // named like the repair's, but not taken by it
        other.snapshot(parentId.toString());
        try
        {
            assertNull(validate(other, parentId));
        }
        finally
        {
            other.clearSnapshot(parentId.toString());
        }
    }

    /**
     * Repair with {@code -dc}, {@code -hosts} or {@code -local} snapshots only the ranges of the first job of the parent
     * session, which its later sessions validate from as well.
     */
    @Test
    public void nonGlobalSnapshotRecordsNothing() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        Util.flush(cfs);
        TimeUUID parentId = prepare(false, false, PreviewKind.NONE, cfs);
        snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, Collections.singletonList(new Range<>(new LongToken(0), new LongToken(100))));
        assertTrue(cfs.snapshotExists(parentId.toString()));

        assertNull(validate(cfs, parentId));
    }

    @Test
    public void snapshotNotTakenByRepairRecordsNothing() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        Util.flush(cfs);
        TimeUUID parentId = prepareFullRepair(cfs);
        cfs.snapshot(parentId.toString());
        try
        {
            assertNull(validate(cfs, parentId));
        }
        finally
        {
            cfs.clearSnapshot(parentId.toString());
        }
    }

    @Test
    public void sessionSnapshotRecordsNothing() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        Util.flush(cfs);
        TimeUUID parentId = prepareFullRepair(cfs);
        snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);
        // without the parent's snapshot, the validation reads one named after its session
        cfs.clearSnapshot(parentId.toString());
        TimeUUID sessionId = nextTimeUUID();
        cfs.snapshot(sessionId.toString());
        try
        {
            assertNull(validate(withClock(VALIDATION_CLOCK_MS), cfs, parentId, sessionId, false, PreviewKind.NONE));
        }
        finally
        {
            if (cfs.snapshotExists(sessionId.toString()))
                cfs.clearSnapshot(sessionId.toString());
        }
    }

    @Test
    @BMRule(name = "fail the repair snapshot",
            targetClass = "org.apache.cassandra.db.repair.CassandraTableRepairManager",
            targetMethod = "snapshot",
            targetLocation = "AT ENTRY",
            action = "throw new java.lang.RuntimeException(\"injected snapshot failure\")")
    public void failedSnapshotKeepsNoTime() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        Util.flush(cfs);
        TimeUUID parentId = prepareFullRepair(cfs);
        ActiveRepairService.ParentRepairSession prs = ActiveRepairService.instance().getParentRepairSession(parentId);
        try
        {
            snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);
            fail("the snapshot should have failed");
        }
        catch (RuntimeException expected)
        {
            // the handler fails the repair
        }

        assertNull(prs.getSnapshotDataFixedAtSec(cfs.metadata.id));
    }

    /**
     * The snapshot flushes only a dirty current memtable; one switched out earlier may still be flushing, its data in
     * no sstable yet.
     */
    @Test
    public void snapshotTimeCoversFlushInFlight() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepareFullRepair(cfs);
        ActiveRepairService.ParentRepairSession prs = ActiveRepairService.instance().getParentRepairSession(parentId);

        whileFlushInFlight(cfs, false, () -> {
            snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);
            return null;
        });

        // a time is kept, and everything accepted before it is in the snapshot: the deletion's sstable too
        assertEquals(Long.valueOf(SNAPSHOT_CLOCK_MS / 1000), prs.getSnapshotDataFixedAtSec(cfs.metadata.id));
        try (Refs<SSTableReader> snapshotted = cfs.getSnapshotSSTableReaders(parentId.toString()))
        {
            assertEquals(1, snapshotted.size());
        }
    }

    /**
     * A flush that fails leaves its memtable flushing, while the wait for it ends all the same.
     */
    @Test
    public void earlierFlushFailedSnapshotKeepsNoTime() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepareFullRepair(cfs);
        ActiveRepairService.ParentRepairSession prs = ActiveRepairService.instance().getParentRepairSession(parentId);

        whileFlushInFlight(cfs, true, () -> {
            snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);
            return null;
        });

        assertTrue(cfs.snapshotExists(parentId.toString()));
        assertNull(prs.getSnapshotDataFixedAtSec(cfs.metadata.id));
    }

    @Test
    public void earlierFlushSucceededValidationTellsTime() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepareFullRepair(cfs);

        assertEquals(Long.valueOf(VALIDATION_CLOCK_MS / 1000), whileFlushInFlight(cfs, false, () -> validate(cfs, parentId)));
    }

    /**
     * The session's snapshots are cleared on the snapshot executor, where the repair snapshot is taken; one removed
     * while the snapshot request waits for the flushes is cleared before the snapshot exists.
     */
    @Test
    public void parentRemovedWhileSnapshotWaitsLeavesNoSnapshot() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepareFullRepair(cfs);
        ActiveRepairService.ParentRepairSession prs = ActiveRepairService.instance().getParentRepairSession(parentId);

        whileFlushInFlight(cfs, false, () -> ActiveRepairService.instance().removeParentRepairSession(parentId), () -> {
            snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);
            return null;
        });
        // the clearing tasks that are queued run in order
        ActiveRepairService.instance().snapshotExecutor.submit(() -> {}).get(1, TimeUnit.MINUTES);

        assertFalse(cfs.snapshotExists(parentId.toString()));
        assertNull(prs.getSnapshotDataFixedAtSec(cfs.metadata.id));
    }

    /**
     * A memtable clean when the time was read, and switched out after the wait, holds only what was accepted after.
     */
    @Test
    public void memtableSwitchedDuringSnapshotStillKeepsTime() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        Util.flush(cfs);
        TimeUUID parentId = prepareFullRepair(cfs);
        ActiveRepairService.ParentRepairSession prs = ActiveRepairService.instance().getParentRepairSession(parentId);
        startNewerFlushAt = "snapshot";
        hookedTable = cfs;

        snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);

        assertFalse(newerFlush.isDone());
        releaseFlush.countDown();
        newerFlush.get(1, TimeUnit.MINUTES);
        assertEquals(Long.valueOf(SNAPSHOT_CLOCK_MS / 1000), prs.getSnapshotDataFixedAtSec(cfs.metadata.id));
    }

    @Test
    public void memtableSwitchedDuringSSTableSelectionStillTellsTime() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        Util.flush(cfs);
        TimeUUID parentId = prepareFullRepair(cfs);
        startNewerFlushAt = "sstable selection";
        hookedTable = cfs;

        Long dataFixedAtSec = validate(cfs, parentId);

        assertFalse(newerFlush.isDone());
        releaseFlush.countDown();
        newerFlush.get(1, TimeUnit.MINUTES);
        assertEquals(Long.valueOf(VALIDATION_CLOCK_MS / 1000), dataFixedAtSec);
    }

    @Test
    public void earlierFlushFailedValidationRecordsNothing() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepareFullRepair(cfs);

        assertNull(whileFlushInFlight(cfs, true, () -> validate(cfs, parentId)));
    }

    /**
     * A memtable switched out after the time was read holds only what was accepted after it.
     */
    @Test
    public void newerFlushInFlightAfterTheWaitStillRecordsTime() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepareFullRepair(cfs);
        startNewerFlushAt = "flush wait";
        hookedTable = cfs;

        Long dataFixedAtSec = validate(cfs, parentId);

        assertFalse(newerFlush.isDone());
        releaseFlush.countDown();
        newerFlush.get(1, TimeUnit.MINUTES);
        assertEquals(Long.valueOf(VALIDATION_CLOCK_MS / 1000), dataFixedAtSec);
    }

    @Test
    @BMRule(name = "fail the flush before the repair snapshot",
            targetClass = "org.apache.cassandra.db.ColumnFamilyStore",
            targetMethod = "forceBlockingFlush",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.isHooked($0)",
            action = "throw new java.lang.RuntimeException(\"injected flush failure\")")
    public void failedFlushBeforeSnapshotKeepsNoTime() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepareFullRepair(cfs);
        ActiveRepairService.ParentRepairSession prs = ActiveRepairService.instance().getParentRepairSession(parentId);
        hookedTable = cfs;
        try
        {
            snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);
            fail("the flush should have failed");
        }
        catch (RuntimeException expected)
        {
            // the handler fails the repair
        }

        assertNull(prs.getSnapshotDataFixedAtSec(cfs.metadata.id));
    }

    /**
     * With a snapshot of the parent's name already there, the repair's snapshot is not taken.
     */
    @Test
    public void existingParentSnapshotKeepsNoTime() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        Util.flush(cfs);
        TimeUUID parentId = prepareFullRepair(cfs);
        cfs.snapshot(parentId.toString());
        try
        {
            snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);

            assertNull(ActiveRepairService.instance().getParentRepairSession(parentId).getSnapshotDataFixedAtSec(cfs.metadata.id));
            assertNull(validate(cfs, parentId));
        }
        finally
        {
            if (cfs.snapshotExists(parentId.toString()))
                cfs.clearSnapshot(parentId.toString());
        }
    }

    /**
     * A time is kept only once its snapshot is complete; one there only after the validation opened the snapshot may
     * belong to sstables it did not see.
     */
    @Test
    @BMRule(name = "keep the snapshot time as the validation opens the snapshot",
            targetClass = "org.apache.cassandra.db.ColumnFamilyStore",
            targetMethod = "getSnapshotSSTableReaders",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.isHooked($0)",
            action = "org.apache.cassandra.repair.purge.PurgeCoverageValidationTest.keepSnapshotTimeLate()")
    public void snapshotTimeKeptAfterValidationStartedIsNotTold() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        Util.flush(cfs);
        TimeUUID parentId = prepareFullRepair(cfs);
        cfs.snapshot(parentId.toString());
        lateSession = ActiveRepairService.instance().getParentRepairSession(parentId);
        hookedTable = cfs;
        try
        {
            assertNull(validate(cfs, parentId));
        }
        finally
        {
            cfs.clearSnapshot(parentId.toString());
        }
    }

    @Test
    public void optionOffRecordsNothing() throws Throwable
    {
        ColumnFamilyStore flushed = createTable(false);
        ColumnFamilyStore snapshotted = createTable(false);
        TimeUUID parentId = prepareFullRepair(flushed, snapshotted);
        snapshot(withClock(SNAPSHOT_CLOCK_MS), snapshotted, parentId, RANGES);

        assertNull(validate(flushed, parentId));
        assertNull(validate(snapshotted, parentId));
        assertNull(ActiveRepairService.instance().getParentRepairSession(parentId).getSnapshotDataFixedAtSec(snapshotted.metadata.id));
    }

    /**
     * Only a full repair can cover deletions: an incremental repair validates only the unrepaired data, also in a
     * validation that, without an incremental session in progress, runs as a full one; a preview syncs nothing.
     */
    @Test
    public void incrementalAndPreviewValidationsRecordNothing() throws Throwable
    {
        assertNull("incremental", validateNewTable(true, true, PreviewKind.NONE));
        assertNull("full validation of an incremental repair", validateNewTable(true, false, PreviewKind.NONE));
        assertNull("preview", validateNewTable(false, false, PreviewKind.ALL));
    }

    private Long validateNewTable(boolean incrementalRepair, boolean incrementalValidation, PreviewKind previewKind) throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepare(true, incrementalRepair, previewKind, cfs);
        return validate(withClock(VALIDATION_CLOCK_MS), cfs, parentId, nextTimeUUID(), incrementalValidation, previewKind);
    }

    /**
     * A preview repair syncs nothing, so its snapshot waits for no flush and keeps no time.
     */
    @Test
    public void previewSnapshotKeepsNoTime() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        TimeUUID parentId = prepare(true, false, PreviewKind.ALL, cfs);
        flushWaited = new CountDownLatch(1);
        hookedTable = cfs;

        snapshot(withClock(SNAPSHOT_CLOCK_MS), cfs, parentId, RANGES);

        assertTrue(cfs.snapshotExists(parentId.toString()));
        assertEquals("the snapshot waited for the table's flushes", 1, flushWaited.getCount());
        assertNull(ActiveRepairService.instance().getParentRepairSession(parentId).getSnapshotDataFixedAtSec(cfs.metadata.id));
    }

    /**
     * With one replica in all the table is unrestricted, so a repair reaching this node shows that the nodes' views of
     * the replication disagree, as while a raise of the replication factor from 1 propagates.
     */
    @Test
    public void validationAtReplicationFactorOneRecordsNothing() throws Throwable
    {
        schemaChange(alterReplicationFactor(KEYSPACE, 1));
        ColumnFamilyStore cfs = createTable(true);

        assertNull(validate(cfs, prepareFullRepair(cfs)));
        assertSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());
    }

    @Test
    public void removingParentSessionOrTerminatingSessionsClearsPurgeCoverage() throws Throwable
    {
        Map<String, Consumer<TimeUUID>> endings = ImmutableMap.of("removing the parent session", ActiveRepairService.instance()::removeParentRepairSession,
                                                                  "terminating the sessions", parentId -> ActiveRepairService.instance().terminateSessions());
        for (Map.Entry<String, Consumer<TimeUUID>> ending : endings.entrySet())
        {
            ColumnFamilyStore cfs = createTable(true);
            TimeUUID parentId = prepareFullRepair(cfs);
            RepairJobDesc desc = new RepairJobDesc(parentId, nextTimeUUID(), cfs.getKeyspaceName(), cfs.getTableName(), RANGES);
            assertNotNull(ending.getKey(), validate(withClock(VALIDATION_CLOCK_MS), cfs, parentId, desc.sessionId, false, PreviewKind.NONE));

            ending.getValue().accept(parentId);

            assertNull(ending.getKey(), ActiveRepairService.instance().getPurgeCoverage(desc));
        }
    }

    /**
     * A validation that finishes after its parent session has been removed, or of a job without one, records nothing.
     */
    @Test
    public void purgeCoverageOfJobWithoutRegisteredParentIsNotKept()
    {
        for (TimeUUID parentId : Arrays.asList(null, nextTimeUUID()))
        {
            RepairJobDesc desc = desc(parentId);

            ActiveRepairService.instance().recordPurgeCoverage(desc, 1000);

            assertNull("parent " + parentId, ActiveRepairService.instance().getPurgeCoverage(desc));
        }
    }
}
