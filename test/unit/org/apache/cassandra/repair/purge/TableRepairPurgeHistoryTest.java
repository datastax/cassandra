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
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExternalResource;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.FBUtilities;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.config.CassandraRelevantProperties.UNSAFE_SYSTEM;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.alterReplicationFactor;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.compaction;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.flagOn;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.historyStore;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.ranges;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.t;
import static org.apache.cassandra.repair.purge.RepairPurgeHistory.EMPTY;
import static org.apache.cassandra.repair.purge.RepairPurgeHistory.NEVER;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class TableRepairPurgeHistoryTest extends CQLTester
{
    private static final long REPAIRED_BEFORE = 100;
    // a node some of the tests add to the ring
    private static final String OTHER = "127.0.0.2";

    // set by the Byteman rule of a test
    private static volatile boolean invalidationWentOn;

    @Rule
    public final ExternalResource flag = flagOn();
    @Rule
    public final FakeRing ring = FakeRing.withPartner();

    private final UUID other = UUID.randomUUID();

    @Before
    public void replicateAtTwo()
    {
        schemaChange(alterReplicationFactor(KEYSPACE, 2));
    }

    private static List<Range<Token>> fullRing()
    {
        return ImmutableList.of(RepairCoveredPurgeTestUtil.fullRing());
    }

    private ColumnFamilyStore createTableStore()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        return getCurrentColumnFamilyStore();
    }

    @Test
    public void recordPersistsAndReloads()
    {
        ColumnFamilyStore cfs = createTableStore();
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);

        RepairPurgeHistory expected = RepairPurgeHistory.add(EMPTY, ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        assertEquals(expected, cfs.getRepairPurgeHistory());
        assertEquals(expected, TableRepairPurgeHistory.load(cfs).raw());
    }

    /**
     * A record is saved once per repair job, so it is left to the commit log rather than flushed: one lost with the end
     * of the commit log only leaves the history behind, and this node purges later.
     */
    @Test
    public void recordIsNotFlushed()
    {
        // the unit tests skip the flushes of system tables
        try (WithProperties properties = new WithProperties().set(UNSAFE_SYSTEM, false))
        {
            ColumnFamilyStore history = historyStore();
            Util.flush(history);
            int sstables = history.getLiveSSTables().size();
            ColumnFamilyStore cfs = createTableStore();

            cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);

            assertEquals("the record was flushed", sstables, history.getLiveSSTables().size());
            assertTrue(history.keyspace.getMetadata().params.durableWrites);
            assertEquals(cfs.getRepairPurgeHistory(), TableRepairPurgeHistory.load(cfs).raw());
        }
    }

    @Test
    public void effectiveMatchesLocalReplicaSet()
    {
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(createTableStore());
        assertEquals(NEVER, history.effective().coveredBefore(t(15)));

        history.record(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);

        assertEquals(REPAIRED_BEFORE, history.effective().coveredBefore(t(15)));
        assertEquals(NEVER, history.effective().coveredBefore(t(25)));
    }

    @Test
    public void effectiveNeverForOtherParticipants()
    {
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(createTableStore());
        history.record(ranges(10, 20), REPAIRED_BEFORE, ImmutableSet.of(UUID.randomUUID()));

        assertEquals(REPAIRED_BEFORE, history.raw().repairedBefore(t(15)));
        assertEquals(NEVER, history.effective().coveredBefore(t(15)));
    }

    @Test
    public void effectiveRecomputedOnRingChange()
    {
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(createTableStore());
        history.record(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        assertEquals(REPAIRED_BEFORE, history.effective().coveredBefore(t(15)));

        // another normal node with token 30 becomes a replica of (1, 30] with the partner, in place of this node
        ring.join(OTHER, other, 30);

        assertEquals(NEVER, history.effective().coveredBefore(t(15)));
    }

    @Test
    public void replicationChangeInvalidatesCachedBound()
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(Keyspace.open(keyspace).getColumnFamilyStore(table));
        ring.join(OTHER, other, 2000);
        history.record(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        assertEquals(REPAIRED_BEFORE, history.effective().coveredBefore(t(15)));

        // the other node becomes a third replica of every token, without any change to the ring
        long ringVersion = ring.tokenMetadata.getRingVersion();
        schemaChange(String.format("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}", keyspace));
        assertEquals(ringVersion, ring.tokenMetadata.getRingVersion());

        assertEquals(NEVER, history.effective().coveredBefore(t(15)));
    }

    @Test
    public void pendingSubRangeIsUncovered()
    {
        ColumnFamilyStore cfs = createTableStore();
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(cfs);
        history.record(fullRing(), REPAIRED_BEFORE, ring.replicas);

        // the bootstrapping node takes (0, 500] of the ring ranges (0, 1] and (1, 999], whose upper bounds are not pending
        ring.startBootstrap(OTHER, other, 500, cfs.keyspace);

        RepairPurgeBound bound = history.effective();
        assertEquals(NEVER, bound.coveredBefore(t(250)));
        assertEquals(NEVER, bound.coveredBefore(t(500)));
        assertEquals(REPAIRED_BEFORE, bound.coveredBefore(t(501)));
        assertEquals(REPAIRED_BEFORE, bound.coveredBefore(t(1000)));
    }

    @Test
    public void pendingChangeInvalidatesCachedBound()
    {
        ColumnFamilyStore cfs = createTableStore();
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(cfs);
        history.record(fullRing(), REPAIRED_BEFORE, ring.replicas);
        assertEquals(REPAIRED_BEFORE, history.effective().coveredBefore(t(250)));

        long ringVersion = ring.tokenMetadata.getRingVersion();
        ring.startBootstrap(OTHER, other, 500, cfs.keyspace);
        assertEquals("the premise of this test is that a bootstrap does not change the ring version",
                     ringVersion, ring.tokenMetadata.getRingVersion());

        assertEquals(NEVER, history.effective().coveredBefore(t(250)));
        assertEquals(REPAIRED_BEFORE, history.effective().coveredBefore(t(750)));

        ring.tokenMetadata.removeBootstrapTokens(Collections.singleton(t(500)));
        ring.calculatePendingRanges(cfs.keyspace);
        assertEquals(ringVersion, ring.tokenMetadata.getRingVersion());

        assertEquals(REPAIRED_BEFORE, history.effective().coveredBefore(t(250)));
    }

    /**
     * A third node, 127.0.0.3, takes token 500 and becomes, with the partner, a replica of (0, 500]: the local node
     * replicates the wrapping range (1000, 0] and (500, 1000], with a gap between them.
     */
    private UUID addNodeOwningAGap()
    {
        return ring.join("127.0.0.3", 500);
    }

    @Test
    public void spanAcrossGapTakesCoveredMinimum()
    {
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(createTableStore());
        addNodeOwningAGap();
        history.record(ranges(1000, 0), REPAIRED_BEFORE, ring.replicas);
        history.record(ranges(500, 1000), 2 * REPAIRED_BEFORE, ring.replicas);

        assertEquals(REPAIRED_BEFORE, history.effective().minCoveredBefore(t(-100), t(700)));
        assertEquals(2 * REPAIRED_BEFORE, history.effective().minCoveredBefore(t(100), t(700)));
    }

    @Test
    public void spanWithUncoveredReplicatedPieceIsNever()
    {
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(createTableStore());
        addNodeOwningAGap();
        history.record(ranges(1000, 0), REPAIRED_BEFORE, ring.replicas);

        assertEquals(NEVER, history.effective().minCoveredBefore(t(-100), t(700)));
    }

    @Test
    public void spanNotReplicatedHereIsUnrestricted()
    {
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(createTableStore());
        addNodeOwningAGap();

        assertEquals(Long.MAX_VALUE, history.effective().minCoveredBefore(t(100), t(400)));
    }

    @Test
    public void pendingPieceThisNodeReplicatesIsNever()
    {
        ColumnFamilyStore cfs = createTableStore();
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(cfs);
        history.record(fullRing(), REPAIRED_BEFORE, ring.replicas);

        // the bootstrapping node takes (0, 500] from this node
        ring.startBootstrap(OTHER, other, 500, cfs.keyspace);

        RepairPurgeBound bound = history.effective();
        assertEquals(NEVER, bound.coveredBefore(t(250)));
        assertEquals(NEVER, bound.minCoveredBefore(t(100), t(400)));
        assertEquals(NEVER, bound.minCoveredBefore());
        assertEquals(REPAIRED_BEFORE, bound.minCoveredBefore(t(600), t(900)));
    }

    @Test
    public void pendingPieceThisNodeIsToReplicateIsNever()
    {
        ColumnFamilyStore cfs = createTableStore();
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(cfs);
        // the other node owns token 500, so this node replicates (500, 1000] and the wrapping (1000, 0], as in addNodeOwningAGap
        ring.join(OTHER, other, 500);
        history.record(ranges(500, 0), REPAIRED_BEFORE, ring.replicas);
        assertEquals(REPAIRED_BEFORE, history.effective().minCoveredBefore());

        // the other node leaves, and this node is to take (0, 500] from it
        ring.tokenMetadata.addLeavingEndpoint(FakeRing.address(OTHER));
        ring.calculatePendingRanges(cfs.keyspace);

        RepairPurgeBound bound = history.effective();
        assertEquals(NEVER, bound.coveredBefore(t(250)));
        assertEquals(NEVER, bound.minCoveredBefore(t(100), t(400)));
        assertEquals(NEVER, bound.minCoveredBefore());
        assertEquals(REPAIRED_BEFORE, bound.minCoveredBefore(t(600), t(900)));
    }

    @Test
    public void pendingPieceNotInvolvingThisNodeIsLeftOut()
    {
        ColumnFamilyStore cfs = createTableStore();
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(cfs);
        addNodeOwningAGap();
        history.record(ranges(1000, 0), REPAIRED_BEFORE, ring.replicas);
        history.record(ranges(500, 1000), REPAIRED_BEFORE, ring.replicas);

        // the bootstrapping node takes (0, 250] of the gap, which this node neither replicates nor is to replicate
        ring.startBootstrap(OTHER, other, 250, cfs.keyspace);

        RepairPurgeBound bound = history.effective();
        assertEquals(NEVER, bound.coveredBefore(t(100)));
        assertEquals(REPAIRED_BEFORE, bound.minCoveredBefore(t(-100), t(700)));
        assertEquals(Long.MAX_VALUE, bound.minCoveredBefore(t(100), t(400)));
        assertEquals(REPAIRED_BEFORE, bound.minCoveredBefore());
    }

    @Test
    public void notInRingCoversNothing()
    {
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(createTableStore());
        history.record(fullRing(), REPAIRED_BEFORE, ring.replicas);

        // the local node keeps its host id but has no tokens, as before it joins
        ring.tokenMetadata.clearUnsafe();
        ring.tokenMetadata.updateHostId(SystemKeyspace.getLocalHostId(), FBUtilities.getBroadcastAddressAndPort());
        ring.join(OTHER, other, 500);

        RepairPurgeBound bound = history.effective();
        assertEquals(NEVER, bound.coveredBefore(t(250)));
        assertEquals(NEVER, bound.minCoveredBefore(t(100), t(400)));
        assertEquals(NEVER, bound.minCoveredBefore(t(600), t(400)));
    }

    /**
     * At replication factor 2 on a one-node ring this node is the only replica of every token: the coverage recorded
     * with the partner no longer applies, and no repair can cover a token again.
     */
    @Test
    public void onlyReplicaIsNever()
    {
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(createTableStore());
        history.record(fullRing(), REPAIRED_BEFORE, ring.replicas);
        assertEquals(REPAIRED_BEFORE, history.effective().minCoveredBefore());

        ring.tokenMetadata.removeEndpoint(ring.partnerAddress);

        RepairPurgeBound bound = history.effective();
        assertEquals(NEVER, bound.coveredBefore(t(15)));
        assertEquals(NEVER, bound.coveredBefore(t(-15)));
        assertEquals(NEVER, bound.minCoveredBefore(t(10), t(20)));
        assertEquals(NEVER, bound.minCoveredBefore(t(600), t(400)));
        assertEquals(NEVER, bound.minCoveredBefore());

        // nor would a record naming this node alone, which no repair makes
        history.record(fullRing(), 2 * REPAIRED_BEFORE, ImmutableSet.of(SystemKeyspace.getLocalHostId()));
        assertEquals(NEVER, history.effective().minCoveredBefore());
    }

    @Test
    public void emptyReplicaSetIsNever()
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 0}");
        String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(Keyspace.open(keyspace).getColumnFamilyStore(table));
        history.record(fullRing(), REPAIRED_BEFORE, ImmutableSet.of());

        RepairPurgeBound bound = history.effective();
        assertEquals(NEVER, bound.coveredBefore(t(250)));
        assertEquals(NEVER, bound.minCoveredBefore(t(100), t(400)));
    }

    @Test
    public void tokenNotReplicatedHereIsNever()
    {
        TableRepairPurgeHistory history = TableRepairPurgeHistory.load(createTableStore());
        UUID third = addNodeOwningAGap();
        // recorded by the replicas of (0, 500], which do not include this node
        history.record(ranges(0, 500), REPAIRED_BEFORE, ImmutableSet.of(third, ring.partner));

        assertEquals(REPAIRED_BEFORE, history.raw().repairedBefore(t(250)));
        assertEquals(NEVER, history.effective().coveredBefore(t(250)));
    }

    @Test
    @BMRules(rules = { @BMRule(name = "Run as an offline tool would",
                               targetClass = "DatabaseDescriptor",
                               targetMethod = "isDaemonInitialized",
                               condition = "callerEquals(\"ColumnFamilyStore.repairPurgeBound\", true)",
                               action = "return false"),
                       @BMRule(name = "Fail any load of the repair purge history",
                               targetClass = "TableRepairPurgeHistory",
                               targetMethod = "load",
                               action = "throw new java.lang.RuntimeException(\"the repair purge history was loaded\")") })
    public void offlineBoundCoversNothingWithoutLoadingHistory()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(true));

        // unit tests run as a daemon; only repairPurgeBound() is told otherwise
        assertTrue(DatabaseDescriptor.isDaemonInitialized());
        assertSame(RepairPurgeBound.NOTHING_COVERED, getCurrentColumnFamilyStore().repairPurgeBound());
    }

    @Test
    public void dropRemovesRows()
    {
        ColumnFamilyStore cfs = createTableStore();
        TableId id = cfs.metadata.id;
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        assertNotEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));

        dropTable("DROP TABLE %s");

        assertEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
    }

    /**
     * A drop removes the rows so that losing the end of the commit log cannot bring them back: a table created again
     * with the same id would find the history of the dropped one. The flush of every table the drop does first to
     * recycle the commit log comes before the removal, so it is left out here.
     */
    @Test
    @BMRule(name = "Recycle no commit log segment on a drop",
            targetClass = "CommitLog",
            targetMethod = "forceRecycleAllSegments(java.util.Collection)",
            action = "return")
    public void dropFlushesRemovalOfRows()
    {
        // the unit tests skip the flushes of system tables
        try (WithProperties properties = new WithProperties().set(UNSAFE_SYSTEM, false))
        {
            ColumnFamilyStore history = historyStore();
            ColumnFamilyStore cfs = createTableStore();
            TableId id = cfs.metadata.id;
            cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
            int sstables = history.getLiveSSTables().size();

            dropTable("DROP TABLE %s");

            assertEquals("the removal was not flushed", sstables + 1, history.getLiveSSTables().size());
            assertTrue(history.getTracker().getView().getCurrentMemtable().isClean());
            assertEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
        }
    }

    @Test
    @BMRule(name = "Recycle no commit log segment on a drop",
            targetClass = "CommitLog",
            targetMethod = "forceRecycleAllSegments(java.util.Collection)",
            action = "return")
    public void dropWithoutRowsDoesNotFlush()
    {
        try (WithProperties properties = new WithProperties().set(UNSAFE_SYSTEM, false))
        {
            ColumnFamilyStore history = historyStore();
            // a record of another table, which a flush would write out
            createTableStore().recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
            createTableStore();
            int sstables = history.getLiveSSTables().size();

            dropTable("DROP TABLE %s");

            assertEquals("the drop flushed", sstables, history.getLiveSSTables().size());
        }
    }

    /**
     * A client, such as a bulk writer, opens the schema without the daemon: it has no repair purge history to remove.
     */
    @Test
    @BMRule(name = "Drop as a client would",
            targetClass = "DatabaseDescriptor",
            targetMethod = "isDaemonInitialized",
            condition = "callerEquals(\"ColumnFamilyStore.invalidate\", true)",
            action = "return false")
    public void dropOutsideServerKeepsRows()
    {
        ColumnFamilyStore cfs = createTableStore();
        TableId id = cfs.metadata.id;
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);

        dropTable("DROP TABLE %s");

        assertNotEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
        assertFalse(cfs.isValid());
    }

    @Test
    public void unloadKeepsRows()
    {
        ColumnFamilyStore cfs = createTableStore();
        TableId id = cfs.metadata.id;
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        RepairPurgeHistory recorded = cfs.getRepairPurgeHistory();

        // unloads the table without dropping its data, as when a tenant moves to other nodes
        cfs.keyspace.dropCf(id, false);

        assertEquals(recorded, SystemKeyspace.loadRepairPurgeHistory(id));
    }

    public static void invalidationWentOn()
    {
        invalidationWentOn = true;
    }

    /**
     * The invalidation does more after the removal, which a failure must not skip: its caller only logs what the
     * invalidation throws.
     */
    @Test
    @BMRules(rules = { @BMRule(name = "Fail the removal of the repair purge history",
                               targetClass = "SystemKeyspace",
                               targetMethod = "removeRepairPurgeHistoryIfPresent",
                               condition = "callerEquals(\"ColumnFamilyStore.invalidate\", true)",
                               action = "throw new java.lang.RuntimeException(\"injected failure\")"),
                       @BMRule(name = "Note that the invalidation goes on after the removal",
                               targetClass = "ColumnFamilyStore",
                               targetMethod = "invalidateCaches",
                               condition = "callerEquals(\"ColumnFamilyStore.invalidate\", true)",
                               action = "org.apache.cassandra.repair.purge.TableRepairPurgeHistoryTest.invalidationWentOn()") })
    public void failedRemovalDoesNotStopDrop() throws Throwable
    {
        ColumnFamilyStore cfs = createTableStore();
        TableId id = cfs.metadata.id;
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
        assertEquals(1, cfs.getLiveSSTables().size());
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        invalidationWentOn = false;

        dropTable("DROP TABLE %s");

        // the rows are left behind, but the table's sstables were still dropped, and its caches invalidated after
        assertNotEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
        assertTrue(cfs.getLiveSSTables().isEmpty());
        assertTrue("the invalidation stopped at the failed removal", invalidationWentOn);
    }

    @Test
    @BMRule(name = "Fail the removal of stale repair purge history",
            targetClass = "SystemKeyspace",
            targetMethod = "removeRepairPurgeHistoryIfPresent",
            action = "throw new java.lang.RuntimeException(\"injected failure\")")
    public void failedCleanupDoesNotStopCreate()
    {
        TableId id = TableId.generate();
        SystemKeyspace.saveRepairPurgeHistory(id, EMPTY, RepairPurgeHistory.add(EMPTY, ranges(10, 20), REPAIRED_BEFORE, ring.replicas));

        // the statement succeeds, and the rows are left behind
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH ID = " + id);
        assertEquals(id, getCurrentColumnFamilyStore().metadata.id);
        assertNotEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));

        // the rest of the schema change is applied: tables added to an existing keyspace...
        TableMetadata first = CreateTableStatement.parse("CREATE TABLE " + createTableName() + " (k int PRIMARY KEY)", KEYSPACE).build();
        TableMetadata second = CreateTableStatement.parse("CREATE TABLE " + createTableName() + " (k int PRIMARY KEY)", KEYSPACE).build();
        SchemaTestUtil.mergeNewTablesLocally(first, second);
        assertNotNull(Keyspace.open(KEYSPACE).getIfExists(first.id));
        assertNotNull(Keyspace.open(KEYSPACE).getIfExists(second.id));

        // ...and with a new keyspace
        String keyspace = createKeyspaceName();
        TableMetadata third = CreateTableStatement.parse("CREATE TABLE t1 (k int PRIMARY KEY)", keyspace).build();
        TableMetadata fourth = CreateTableStatement.parse("CREATE TABLE t2 (k int PRIMARY KEY)", keyspace).build();
        SchemaTestUtil.announceNewKeyspace(KeyspaceMetadata.create(keyspace, KeyspaceParams.simple(1), Tables.of(third, fourth)));
        assertNotNull(Keyspace.open(keyspace).getIfExists(third.id));
        assertNotNull(Keyspace.open(keyspace).getIfExists(fourth.id));
    }

    @Test
    public void dropIndexKeepsHistory()
    {
        ColumnFamilyStore cfs = createTableStore();
        String index = createIndex("CREATE INDEX ON %s(v) USING 'legacy_local_table'");
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        RepairPurgeHistory recorded = cfs.getRepairPurgeHistory();

        // the index table has the id of the base table
        dropIndex("DROP INDEX %s." + index);

        assertEquals(recorded, SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    /**
     * Saves (10, 20] under the id as a run whose clock was an hour ahead of this one would have, as a node finds after
     * its clock went back across a restart.
     *
     * @return the timestamp of the row
     */
    private long saveAheadOfClock(TableId id)
    {
        long timestamp = ClientState.getTimestamp() + TimeUnit.HOURS.toMicros(1);
        saveRow(id, 10, 20, timestamp);
        return timestamp;
    }

    /**
     * Saves the row of (start, end] under the id with the timestamp given, and checks it without loading the history,
     * which would raise the timestamps of the saves after it above the row.
     */
    private void saveRow(TableId id, long start, long end, long timestamp)
    {
        Token.TokenFactory tokens = Murmur3Partitioner.instance.getTokenFactory();
        String cql = "INSERT INTO system.%s (table_id, range_end, coverage) VALUES (?, ?, (?, ?, ?)) USING TIMESTAMP ?";
        QueryProcessor.executeInternal(String.format(cql, SystemKeyspace.REPAIR_PURGE_HISTORY), id.asUUID(),
                                       tokens.toByteArray(t(end)), tokens.toByteArray(t(start)), REPAIRED_BEFORE, ring.replicas,
                                       timestamp);
        assertEquals(timestamp, writeTime(id, t(end)));
    }

    @Test
    public void dropRemovesRowsAheadOfClock()
    {
        TableId id = createTableStore().metadata.id;
        saveAheadOfClock(id);

        dropTable("DROP TABLE %s");

        assertEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
    }

    @Test
    public void createRemovesRowsAheadOfClock()
    {
        TableId id = TableId.generate();
        saveAheadOfClock(id);

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH ID = " + id);

        assertEquals(EMPTY, getCurrentColumnFamilyStore().getRepairPurgeHistory());
        assertEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
    }

    /**
     * The removal of rows ahead of the clock is ahead of the clock too; the records saved after it are above it.
     */
    @Test
    public void recordAfterRemovingRowsAheadOfClockLoads()
    {
        // removed by the drop, then a table created again with the same id
        TableId dropped = createTableStore().metadata.id;
        saveAheadOfClock(dropped);
        dropTable("DROP TABLE %s");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH ID = " + dropped);
        assertRecordLoads(getCurrentColumnFamilyStore());

        // removed when a table is created under the id
        TableId reused = TableId.generate();
        saveAheadOfClock(reused);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH ID = " + reused);
        assertRecordLoads(getCurrentColumnFamilyStore());
    }

    /**
     * The saves after a load of the history are above its rows, also above those a run whose clock was ahead of this
     * one's saved: the history of the run before does not shadow them. They are above the newest row, which here is
     * not the last one read, as rows are read by range_end.
     */
    @Test
    public void recordAfterLoadingRowsAheadOfClockLoads()
    {
        ColumnFamilyStore cfs = createTableStore();
        TableId id = cfs.metadata.id;
        long newest = saveAheadOfClock(id);
        saveRow(id, 30, 40, newest - TimeUnit.MINUTES.toMicros(1));
        // as in a process started since the rows were saved, no save of this one is above them yet
        TableId unrelated = TableId.generate();
        SystemKeyspace.saveRepairPurgeHistory(unrelated, EMPTY, RepairPurgeHistory.add(EMPTY, ranges(10, 20), REPAIRED_BEFORE, ring.replicas));
        assertTrue("a save of this process is already above the newest row", writeTime(unrelated, t(20)) < newest);
        RepairPurgeHistory newestRow = RepairPurgeHistory.add(EMPTY, ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        RepairPurgeHistory loaded = RepairPurgeHistory.add(newestRow, ranges(30, 40), REPAIRED_BEFORE, ring.replicas);
        assertEquals(loaded, cfs.getRepairPurgeHistory());

        // covers (10, 20] later, so writes the newest row again
        cfs.recordRepairPurgeCoverage(ranges(10, 20), 2 * REPAIRED_BEFORE, ring.replicas);

        RepairPurgeHistory recorded = RepairPurgeHistory.add(loaded, ranges(10, 20), 2 * REPAIRED_BEFORE, ring.replicas);
        assertEquals(recorded, cfs.getRepairPurgeHistory());
        assertEquals(recorded, SystemKeyspace.loadRepairPurgeHistory(id));
    }

    private void assertRecordLoads(ColumnFamilyStore cfs)
    {
        cfs.recordRepairPurgeCoverage(ranges(30, 40), REPAIRED_BEFORE, ring.replicas);

        RepairPurgeHistory recorded = RepairPurgeHistory.add(EMPTY, ranges(30, 40), REPAIRED_BEFORE, ring.replicas);
        assertEquals(recorded, cfs.getRepairPurgeHistory());
        assertEquals(recorded, SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    @Test
    public void recreatedTableStartsEmpty()
    {
        ColumnFamilyStore cfs = createTableStore();
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);

        dropTable("DROP TABLE %s");
        schemaChange(String.format("CREATE TABLE %s.%s (k int PRIMARY KEY, v int)", KEYSPACE, cfs.name));

        assertEquals(EMPTY, Keyspace.open(KEYSPACE).getColumnFamilyStore(cfs.name).getRepairPurgeHistory());
    }

    @Test
    public void truncateKeepsHistory() throws Throwable
    {
        ColumnFamilyStore cfs = createTableStore();
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        RepairPurgeHistory recorded = cfs.getRepairPurgeHistory();

        execute("TRUNCATE %s");

        assertEquals(recorded, cfs.getRepairPurgeHistory());
        assertEquals(recorded, SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    @Test
    public void recordWritesOnlyRowsItChanges()
    {
        ColumnFamilyStore cfs = createTableStore();
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        long written = writeTime(cfs.metadata.id, t(20));

        cfs.recordRepairPurgeCoverage(ranges(30, 40), REPAIRED_BEFORE, ring.replicas);
        // older than what (10, 20] has, so it changes nothing
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE - 1, ring.replicas);

        assertEquals(written, writeTime(cfs.metadata.id, t(20)));
        assertEquals(cfs.getRepairPurgeHistory(), SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    private static long writeTime(TableId id, Token rangeEnd)
    {
        String cql = "SELECT writetime(coverage) FROM system.%s WHERE table_id=? AND range_end=?";
        return QueryProcessor.executeInternal(String.format(cql, SystemKeyspace.REPAIR_PURGE_HISTORY),
                                              id.asUUID(), Murmur3Partitioner.instance.getTokenFactory().toByteArray(rangeEnd))
                             .one().getLong("writetime(coverage)");
    }

    /**
     * Each row is coverage a record saved, whatever the other rows are: when only part of a save is in the table, the
     * history loads behind.
     */
    @Test
    public void partOfSaveLoadsBehind() throws Throwable
    {
        TableId id = TableId.generate();
        assertPartOfSaveLoadsBehind(id, id.toString());
    }

    @Test
    public void partOfSaveOfExistingTableWarnsNamingTable() throws Throwable
    {
        ColumnFamilyStore cfs = createTableStore();
        assertPartOfSaveLoadsBehind(cfs.metadata.id, cfs.metadata.toString());
    }

    private void assertPartOfSaveLoadsBehind(TableId id, String warnedName) throws Throwable
    {
        RepairPurgeHistory first = RepairPurgeHistory.add(EMPTY, ranges(10, 30), REPAIRED_BEFORE, ring.replicas);
        SystemKeyspace.saveRepairPurgeHistory(id, EMPTY, first);

        withLogAppender(SystemKeyspace.class, appender -> {
            assertEquals(first, SystemKeyspace.loadRepairPurgeHistory(id));
            assertEquals(0, rowsLeftOutWarnings(appender, warnedName));

            // a record of (20, 40] writes (10, 20] and (20, 40] and removes (10, 30]; only its row of (20, 40] is left
            RepairPurgeHistory second = RepairPurgeHistory.add(EMPTY, ranges(20, 40), 2 * REPAIRED_BEFORE, ring.replicas);
            SystemKeyspace.saveRepairPurgeHistory(id, EMPTY, second);

            assertEquals(first, SystemKeyspace.loadRepairPurgeHistory(id));
            assertEquals(1, rowsLeftOutWarnings(appender, warnedName));
        });
    }

    private static long rowsLeftOutWarnings(ListAppender<ILoggingEvent> appender, String warnedName)
    {
        return appender.list.stream()
                            .filter(event -> event.getLevel() == Level.WARN
                                             && event.getFormattedMessage().contains("repair purge history of " + warnedName + ' ')
                                             && event.getFormattedMessage().contains("left out"))
                            .count();
    }

    /**
     * Should two saves of a row ever get the same timestamp, they leave one of the two segments whole: a negative start
     * sorts after a positive one as bytes, and 200 after 100, so a row merged column by column would cover (-10, 10]
     * before 200, which no save recorded.
     */
    @Test
    @BMRule(name = "Give every save the same timestamp",
            targetClass = "SystemKeyspace",
            targetMethod = "nextRepairPurgeHistoryTimestamp()",
            condition = "callerEquals(\"SystemKeyspace.saveRepairPurgeHistory\", true)",
            action = "return 1000000L")
    public void savesWithEqualTimestampsLoadAsOneOfThem()
    {
        TableId id = TableId.generate();
        RepairPurgeHistory first = RepairPurgeHistory.add(EMPTY, ranges(-10, 30), REPAIRED_BEFORE, ring.replicas);
        RepairPurgeHistory second = RepairPurgeHistory.add(EMPTY, ranges(10, 30), 2 * REPAIRED_BEFORE,
                                                           ImmutableSet.of(ring.partner, other));
        SystemKeyspace.saveRepairPurgeHistory(id, EMPTY, first);
        SystemKeyspace.saveRepairPurgeHistory(id, EMPTY, second);

        assertEquals("the saves did not get the same timestamp", 1000000L, writeTime(id, t(30)));
        RepairPurgeHistory loaded = SystemKeyspace.loadRepairPurgeHistory(id);
        RepairPurgeHistoryTest.assertCoversOnlyAsRecorded(loaded, ImmutableList.of(first, second));
        // of two cells with the same timestamp the one with the larger value wins, here the first save's
        assertEquals(first, loaded);
    }

    /**
     * What loads from the table is the history in memory after each of many random records, whose ranges overlap,
     * split and merge segments, and whose entries supersede others or lose to them; also with the rows and removals
     * flushed and compacted, and for a table created again with the ID of a dropped one.
     */
    @Test
    public void loadEqualsMemoryAfterRandomRecords()
    {
        Random random = new Random(20261210);
        ColumnFamilyStore history = historyStore();
        ColumnFamilyStore cfs = createTableStore();
        TableId id = cfs.metadata.id;
        recordRandomly(cfs, random, 0, 1000);

        Util.flush(history);
        assertEquals(cfs.getRepairPurgeHistory(), SystemKeyspace.loadRepairPurgeHistory(id));
        recordRandomly(cfs, random, 1000, 2000);
        Util.flush(history);
        history.forceMajorCompaction();
        assertEquals(cfs.getRepairPurgeHistory(), SystemKeyspace.loadRepairPurgeHistory(id));

        dropTable("DROP TABLE %s");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH ID = " + id);
        ColumnFamilyStore recreated = getCurrentColumnFamilyStore();
        assertEquals(EMPTY, recreated.getRepairPurgeHistory());
        assertEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
        recordRandomly(recreated, random, 2000, 2500);
    }

    /**
     * Records {@code from} to {@code to}, each of one to three random ranges, mostly later than the records before it,
     * by one of a few sets of participants, and checks after each that the history loads as it is in memory.
     */
    private void recordRandomly(ColumnFamilyStore cfs, Random random, int from, int to)
    {
        List<Set<UUID>> participants = ImmutableList.of(ring.replicas, ImmutableSet.of(ring.partner, other), ImmutableSet.of(ring.partner), ImmutableSet.of());
        for (int record = from; record < to; ++record)
        {
            List<Range<Token>> ranges = new ArrayList<>();
            for (int i = random.nextInt(3); i >= 0; --i)
                ranges.add(randomRange(random));

            cfs.recordRepairPurgeCoverage(ranges, record / 2 + random.nextInt(10), participants.get(random.nextInt(participants.size())));

            assertEquals("after record " + record, cfs.getRepairPurgeHistory(), SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
        }
    }

    /**
     * A range between two of the nine positions of one of three arcs of a ring of 40 positions: few, so that ranges
     * overlap, split and merge segments; and apart, so that the ring between the arcs is never covered, as the ranges a
     * node does not replicate. One arc runs through the minimum token, at position 0, so that ranges start and end at
     * it, and wrap past it.
     */
    private static Range<Token> randomRange(Random random)
    {
        int arc = new int[]{ 36, 10, 22 }[random.nextInt(3)];
        int left = random.nextInt(8);
        int right = left + 1 + random.nextInt(8 - left);
        return new Range<>(position(arc + left), position(arc + right));
    }

    private static Token position(int position)
    {
        // negative tokens too, which the table does not keep in token order
        return position % 40 == 0 ? Murmur3Partitioner.instance.getMinimumToken() : t(position % 40 * 100 - 2000);
    }
}
