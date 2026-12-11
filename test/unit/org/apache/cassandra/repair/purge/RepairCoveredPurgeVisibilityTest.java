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

import java.lang.reflect.Field;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExternalResource;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.service.StorageService;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.OPTION;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.alterReplicationFactor;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.compaction;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.flagOn;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.range;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.ranges;
import static org.apache.cassandra.repair.purge.RepairPurgeHistory.NEVER;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class RepairCoveredPurgeVisibilityTest extends CQLTester
{
    // while set, the byteman rules of a test have the commit log not yet replayed, as at startup
    public static volatile boolean replayPending;

    // what reading the gauge and the getter gave while a table was dropped, set by the byteman rule of the test
    private static volatile boolean ranWhileDropped;
    private static volatile Long gaugeWhileDropped;
    private static volatile Throwable gaugeFailureWhileDropped;
    private static volatile Throwable getterFailureWhileDropped;

    @Rule
    public final ExternalResource flag = flagOn();
    @Rule
    public final FakeRing ring = FakeRing.withPartner();

    @Before
    public void replicateAtTwo()
    {
        schemaChange(alterReplicationFactor(KEYSPACE, 2));
    }

    private ColumnFamilyStore createTable(boolean onlyPurgeRepairCovered)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(onlyPurgeRepairCovered));
        return getCurrentColumnFamilyStore();
    }

    private void cover(ColumnFamilyStore cfs, long left, long right, long repairedBefore)
    {
        cfs.recordRepairPurgeCoverage(ranges(left, right), repairedBefore, ring.replicas);
    }

    private static long gauge(ColumnFamilyStore cfs)
    {
        return cfs.metric.oldestRepairCoveredBefore.getValue();
    }

    private static String history(ColumnFamilyStore cfs)
    {
        return StorageService.instance.getRepairPurgeHistory(cfs.getKeyspaceName(), cfs.name);
    }

    @Test
    public void mbeanShowsRecordedRange()
    {
        ColumnFamilyStore cfs = createTable(true);
        cover(cfs, 10, 20, 100);

        assertEquals(OPTION + "=true, OldestRepairCoveredBefore=" + NEVER +
                     ", recorded=RepairPurgeHistory{(10, 20]=100/" + ring.replicas + '}',
                     history(cfs));
    }

    @Test
    public void mbeanShowsRecordedRangeNoLongerEffective()
    {
        ColumnFamilyStore cfs = createTable(true);
        cover(cfs, 0, 1000, 100);
        cover(cfs, 1000, 0, 200);
        String recorded = "recorded=RepairPurgeHistory{(min, 0]=200/" + ring.replicas + ", (0, 1000]=100/" + ring.replicas +
                          ", (1000, min]=200/" + ring.replicas + '}';
        assertEquals(OPTION + "=true, OldestRepairCoveredBefore=100, " + recorded, history(cfs));

        // another node starts to bootstrap with token 500 and takes (0, 500]: the recorded replica set no longer applies
        ring.startBootstrap("127.0.0.2", UUID.randomUUID(), 500, cfs.keyspace);

        assertEquals(OPTION + "=true, OldestRepairCoveredBefore=" + NEVER + ", " + recorded, history(cfs));
    }

    @Test
    @BMRules(rules = { @BMRule(name = "The commit log is not replayed yet",
                               targetClass = "CommitLog",
                               targetMethod = "isReplayed",
                               condition = "org.apache.cassandra.repair.purge.RepairCoveredPurgeVisibilityTest.replayPending",
                               action = "return false"),
                       @BMRule(name = "Fail a load of the repair purge history before the replay",
                               targetClass = "TableRepairPurgeHistory",
                               targetMethod = "load",
                               condition = "org.apache.cassandra.repair.purge.RepairCoveredPurgeVisibilityTest.replayPending",
                               action = "throw new java.lang.RuntimeException(\"the repair purge history was loaded before the replay\")") })
    public void nothingCoveredUntilCommitLogReplayed()
    {
        ColumnFamilyStore cfs = createTable(true);
        // the history as stored, which this store has not loaded
        RepairPurgeHistory stored = RepairPurgeHistory.add(RepairPurgeHistory.EMPTY, ImmutableList.of(range(0, 1000), range(1000, 0)),
                                                           100, ring.replicas);
        SystemKeyspace.saveRepairPurgeHistory(cfs.metadata.id, RepairPurgeHistory.EMPTY, stored);

        replayPending = true;
        try
        {
            assertEquals(NEVER, gauge(cfs));
            assertEquals(OPTION + "=true, OldestRepairCoveredBefore=" + NEVER + ", recorded=not loaded: commit log not replayed", history(cfs));
            assertThatThrownBy(() -> cover(cfs, 10, 20, 200)).isInstanceOf(IllegalStateException.class);
        }
        finally
        {
            replayPending = false;
        }

        assertEquals(100, gauge(cfs));
        // as loaded: a set of participants is read back in its own order
        RepairPurgeHistory loaded = SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id);
        assertEquals(stored, loaded);
        assertEquals(OPTION + "=true, OldestRepairCoveredBefore=100, recorded=" + loaded, history(cfs));
    }

    /**
     * The gauge and the getter are read while the commit log replays on every start, so only the paths that purge or
     * record tell, once, that the history waits for the replay.
     */
    @Test
    @BMRule(name = "The commit log is not replayed yet",
            targetClass = "CommitLog",
            targetMethod = "isReplayed",
            condition = "org.apache.cassandra.repair.purge.RepairCoveredPurgeVisibilityTest.replayPending",
            action = "return false")
    public void onlyPurgeAndRecordPathsWarnBeforeReplay() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        // warned once per process, perhaps by another test already
        Field warned = ColumnFamilyStore.class.getDeclaredField("warnedOfRepairPurgeHistoryBeforeReplay");
        warned.setAccessible(true);
        ((AtomicBoolean) warned.get(null)).set(false);

        replayPending = true;
        try
        {
            withLogAppender(ColumnFamilyStore.class, appender -> {
                assertEquals(NEVER, gauge(cfs));
                history(cfs);
                assertEquals(RepairPurgeHistory.EMPTY, cfs.getRepairPurgeHistory());
                assertEquals(0, warningsBeforeReplay(appender));

                assertSame(RepairPurgeBound.NOTHING_COVERED, cfs.repairPurgeBound());
                assertSame(RepairPurgeBound.NOTHING_COVERED, cfs.repairPurgeBound());
                assertThatThrownBy(() -> cover(cfs, 10, 20, 100)).isInstanceOf(IllegalStateException.class);
                assertEquals(1, warningsBeforeReplay(appender));
            });
        }
        finally
        {
            replayPending = false;
        }
    }

    private static long warningsBeforeReplay(ListAppender<ILoggingEvent> appender)
    {
        return appender.list.stream()
                            .filter(event -> event.getLevel() == Level.WARN && event.getFormattedMessage().startsWith("Not loading the repair purge history"))
                            .count();
    }

    @Test
    @BMRule(name = "Read the gauge and the getter while the table is dropped",
            targetClass = "ColumnFamilyStore",
            targetMethod = "invalidate(boolean, boolean)",
            targetLocation = "AFTER INVOKE removeRepairPurgeHistoryIfPresent",
            action = "org.apache.cassandra.repair.purge.RepairCoveredPurgeVisibilityTest.readWhileDropped($0)")
    public void gaugeAndGetterSurviveDrop()
    {
        ColumnFamilyStore cfs = createTable(true);
        // stored, but not loaded by the store: the gauge loads it only once the drop has removed it
        SystemKeyspace.saveRepairPurgeHistory(cfs.metadata.id, RepairPurgeHistory.EMPTY,
                                              RepairPurgeHistory.add(RepairPurgeHistory.EMPTY, ranges(0, 0), 100, ring.replicas));

        dropTable("DROP TABLE %s");

        assertTrue("the rule did not run", ranWhileDropped);
        assertNull(gaugeFailureWhileDropped);
        assertEquals(Long.valueOf(NEVER), gaugeWhileDropped);
        assertTrue(String.valueOf(getterFailureWhileDropped), getterFailureWhileDropped instanceof IllegalArgumentException);

        assertEquals(NEVER, gauge(cfs));
        assertThatThrownBy(() -> history(cfs)).isInstanceOf(IllegalArgumentException.class)
                                              .hasMessageContaining(cfs.name);
    }

    public static void readWhileDropped(ColumnFamilyStore cfs)
    {
        ranWhileDropped = true;
        try
        {
            gaugeWhileDropped = gauge(cfs);
        }
        catch (Throwable t)
        {
            gaugeFailureWhileDropped = t;
        }
        try
        {
            history(cfs);
        }
        catch (Throwable t)
        {
            getterFailureWhileDropped = t;
        }
    }

    @Test
    public void mbeanRejectsUnknownKeyspaceOrTable()
    {
        assertThatThrownBy(() -> StorageService.instance.getRepairPurgeHistory("no_such_keyspace", "t"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("no_such_keyspace");
        assertThatThrownBy(() -> StorageService.instance.getRepairPurgeHistory(KEYSPACE, "no_such_table"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("no_such_table");
    }

    @Test
    @BMRule(name = "Fail any load of the repair purge history",
            targetClass = "TableRepairPurgeHistory",
            targetMethod = "load",
            action = "throw new java.lang.RuntimeException(\"the repair purge history was loaded\")")
    public void gaugeMaxWhenOptionOff()
    {
        ColumnFamilyStore cfs = createTable(false);

        assertEquals(Long.MAX_VALUE, gauge(cfs));

        // the rule is in place: with the option on, the same read loads the history
        ColumnFamilyStore withOption = createTable(true);
        assertThatThrownBy(() -> gauge(withOption)).hasMessage("the repair purge history was loaded");
    }

    @Test
    public void gaugeMaxAtReplicationFactorOne()
    {
        schemaChange(alterReplicationFactor(KEYSPACE, 1));
        ColumnFamilyStore cfs = createTable(true);

        assertEquals(Long.MAX_VALUE, gauge(cfs));
    }

    @Test
    public void gaugeNeverWhenAnyLocalRangeUncovered()
    {
        ColumnFamilyStore cfs = createTable(true);
        assertEquals(NEVER, gauge(cfs));

        // (1000, 0] is left uncovered
        cover(cfs, 0, 1000, 100);

        assertEquals(NEVER, gauge(cfs));
    }

    @Test
    public void gaugeIsMinimumWhenAllCovered()
    {
        ColumnFamilyStore cfs = createTable(true);
        cover(cfs, 0, 1000, 100);
        cover(cfs, 1000, 0, 200);

        assertEquals(100, gauge(cfs));
    }

    @Test
    public void gaugeLeavesOutRangesNotReplicatedHere()
    {
        ColumnFamilyStore cfs = createTable(true);
        // another node takes token 500 and becomes, with the partner, a replica of (0, 500] in place of this node; no
        // repair covers it
        ring.join("127.0.0.3", 500);
        cover(cfs, 500, 1000, 100);
        cover(cfs, 1000, 0, 200);

        assertEquals(100, gauge(cfs));
    }

    @Test
    public void gaugeLeavesOutPendingRangesNotInvolvingThisNode()
    {
        ColumnFamilyStore cfs = createTable(true);
        ring.join("127.0.0.3", 500);
        cover(cfs, 500, 1000, 100);
        cover(cfs, 1000, 0, 200);

        // another node starts to bootstrap and takes (0, 250] from the replicas of (0, 500], which do not include this node
        ring.startBootstrap("127.0.0.2", UUID.randomUUID(), 250, cfs.keyspace);

        assertEquals(100, gauge(cfs));
    }

    @Test
    public void gaugeMaxForIndexTable()
    {
        ColumnFamilyStore cfs = createTable(true);
        createIndex("CREATE INDEX ON %s(v) USING 'legacy_local_table'");
        ColumnFamilyStore index = Iterables.getOnlyElement(cfs.indexManager.getAllIndexColumnFamilyStores());
        assertTrue("the index table has the option of its base table", index.onlyPurgeRepairCoveredTombstones());

        assertEquals(NEVER, gauge(cfs));
        assertEquals(Long.MAX_VALUE, gauge(index));
    }

    @Test
    public void gaugeNeverWhenNotInRing()
    {
        ColumnFamilyStore cfs = createTable(true);
        cover(cfs, 0, 1000, 100);
        cover(cfs, 1000, 0, 100);
        assertEquals(100, gauge(cfs));

        // as on a node starting for the first time, or bootstrapping, before it is in the ring
        ring.tokenMetadata.clearUnsafe();

        assertEquals(NEVER, gauge(cfs));
    }
}
