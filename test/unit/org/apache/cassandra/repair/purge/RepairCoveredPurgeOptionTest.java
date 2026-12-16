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

import java.util.Map;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExternalResource;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.locator.SimpleStrategy;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;

import static org.apache.cassandra.config.CassandraRelevantProperties.DATACENTER_SKIP_NAME_VALIDATION;
import static org.apache.cassandra.config.CassandraRelevantProperties.UNSAFE_SYSTEM;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.OPTION;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.alterReplicationFactor;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.compaction;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.flagOn;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.historyStore;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.ranges;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.t;
import static org.apache.cassandra.repair.purge.RepairPurgeHistory.EMPTY;
import static org.apache.cassandra.repair.purge.RepairPurgeHistory.NEVER;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class RepairCoveredPurgeOptionTest extends CQLTester
{
    private static final String FLAG = "repair_covered_tombstone_purge_enabled";
    private static final long REPAIRED_BEFORE = 100;

    @Rule
    public final ExternalResource flag = flagOn();
    @Rule
    public final FakeRing ring = FakeRing.withPartner();

    @Before
    public void replicateAtTwo()
    {
        schemaChange(alterReplicationFactor(KEYSPACE, 2));
    }

    private ColumnFamilyStore createTableWithOption()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(true));
        return getCurrentColumnFamilyStore();
    }

    private static void alterReplication(String replication)
    {
        schemaChange(String.format("ALTER KEYSPACE %s WITH replication = %s", KEYSPACE, replication));
    }

    private RepairPurgeHistory saveStaleHistory(TableId id)
    {
        RepairPurgeHistory stale = RepairPurgeHistory.add(EMPTY, ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        SystemKeyspace.saveRepairPurgeHistory(id, EMPTY, stale);
        assertEquals(stale, SystemKeyspace.loadRepairPurgeHistory(id));
        return stale;
    }

    private static KeyspaceMetadata keyspaceWithTable(String keyspace, TableId id)
    {
        TableMetadata table = CreateTableStatement.parse("CREATE TABLE t (k int PRIMARY KEY, v int) WITH ID = " + id, keyspace).build();
        return KeyspaceMetadata.create(keyspace, KeyspaceParams.simple(1), Tables.of(table));
    }

    private ColumnFamilyStore createIndexStore(ColumnFamilyStore cfs)
    {
        createIndex("CREATE INDEX ON %s(v) USING 'legacy_local_table'");
        ColumnFamilyStore index = Iterables.getOnlyElement(cfs.indexManager.getAllIndexColumnFamilyStores());
        assertTrue(index.isIndex());
        assertEquals("the premise of these tests is that an index table has the ID of its base table",
                     cfs.metadata.id, index.metadata.id);
        return index;
    }

    @Test
    public void optionRejectedWhenFlagOff()
    {
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);

        assertThatThrownBy(() -> createTableMayThrow("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(true)))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining(FLAG);
        assertNull(Schema.instance.getTableMetadata(KEYSPACE, currentTable()));
    }

    /**
     * The key is stored and sent to other nodes whatever its value, and a node without the option cannot load it.
     */
    @Test
    public void optionFalseRejectedWhenFlagOff()
    {
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);

        assertThatThrownBy(() -> createTableMayThrow("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(false)))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining(FLAG);
        assertNull(Schema.instance.getTableMetadata(KEYSPACE, currentTable()));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertThatThrownBy(() -> alterTableMayThrow("ALTER TABLE %s WITH " + compaction("LeveledCompactionStrategy", false)))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining(FLAG);
        assertFalse(getCurrentColumnFamilyStore().metadata().params.compaction.options().containsKey(OPTION));
    }

    @Test
    public void optionOmittedAcceptedWhenFlagOff()
    {
        ColumnFamilyStore cfs = createTableWithOption();
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);

        // drops the key from a table that has it
        alterTable("ALTER TABLE %s WITH compaction = {'class': 'LeveledCompactionStrategy'}");
        assertFalse(cfs.metadata().params.compaction.options().containsKey(OPTION));
        assertFalse(cfs.onlyPurgeRepairCoveredTombstones());

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        assertFalse(getCurrentColumnFamilyStore().metadata().params.compaction.options().containsKey(OPTION));
    }

    @Test
    public void optionValueMustBeBoolean()
    {
        assertThatThrownBy(() -> createTableMayThrow("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " +
                                                     "{'class': 'SizeTieredCompactionStrategy', '" + OPTION + "': 'yes'}"))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("'" + OPTION + "' should be either 'true' or 'false'");

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertThatThrownBy(() -> alterTableMayThrow("ALTER TABLE %s WITH compaction = " +
                                                    "{'class': 'SizeTieredCompactionStrategy', '" + OPTION + "': 'yes'}"))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("'" + OPTION + "' should be either 'true' or 'false'");
    }

    /**
     * Parsing compaction params validates them, and it is how the schema loaded at startup or received from other
     * nodes is read.
     */
    @Test
    public void schemaLoadAcceptsAnyValue()
    {
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);

        CompactionParams params = CompactionParams.fromMap(ImmutableMap.of("class", "SizeTieredCompactionStrategy", OPTION, "yes"));
        assertEquals("yes", params.options().get(OPTION));
    }

    @Test
    public void boundUnrestrictedWhenOff()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertFalse(cfs.onlyPurgeRepairCoveredTombstones());
        assertSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());

        // covered or not, a table without the option is unrestricted
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        assertSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());
    }

    @Test
    public void boundNeverWhenOnAndUnrepaired()
    {
        ColumnFamilyStore cfs = createTableWithOption();

        RepairPurgeBound bound = cfs.repairPurgeBound();
        assertEquals(NEVER, bound.coveredBefore(t(15)));
        assertEquals(NEVER, bound.coveredBefore(t(-15)));
        assertEquals(NEVER, bound.minCoveredBefore(t(10), t(20)));
    }

    @Test
    public void boundFollowsRecordedCoverage()
    {
        ColumnFamilyStore cfs = createTableWithOption();

        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);

        assertEquals(REPAIRED_BEFORE, cfs.repairPurgeBound().coveredBefore(t(15)));
        assertEquals(NEVER, cfs.repairPurgeBound().coveredBefore(t(25)));
    }

    @Test
    public void indexTableUnrestricted()
    {
        ColumnFamilyStore index = createIndexStore(createTableWithOption());

        // the index table has the compaction params of its base table, so the option is on for it as well
        assertTrue(index.onlyPurgeRepairCoveredTombstones());
        assertSame(RepairPurgeBound.UNRESTRICTED, index.repairPurgeBound());
    }

    /**
     * With one replica in all, no other replica can have missed a deletion, and no repair can cover one.
     */
    @Test
    public void replicationFactorOneUnrestricted()
    {
        ColumnFamilyStore cfs = createTableWithOption();

        for (String replication : ImmutableList.of("{'class': 'SimpleStrategy', 'replication_factor': 1}",
                                                   "{'class': 'NetworkTopologyStrategy', 'datacenter1': 1}"))
        {
            alterReplication(replication);
            assertSame(replication, RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());
        }
    }

    /**
     * The replication factor counts the replicas of every datacenter, here one with no node: this node is then the only
     * replica of the ranges it holds, which no repair can cover.
     */
    @Test
    public void replicationFactorCountsEveryDatacenter()
    {
        ColumnFamilyStore cfs = createTableWithOption();

        try (WithProperties properties = new WithProperties().set(DATACENTER_SKIP_NAME_VALIDATION, true))
        {
            alterReplication("{'class': 'NetworkTopologyStrategy', 'datacenter1': 1, 'dc2': 1}");
        }

        assertEquals(2, cfs.keyspace.getReplicationStrategy().getReplicationFactor().allReplicas);
        assertNotSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());
        assertEquals(NEVER, cfs.repairPurgeBound().minCoveredBefore());
    }

    /**
     * EverywhereStrategy takes its replication factor from the ring, which is 1 on a node that has not heard of its
     * peers yet, so it never counts as one replica in all.
     */
    @Test
    public void everywhereStrategyAloneInRingNotUnrestricted()
    {
        alterReplication("{'class': 'EverywhereStrategy'}");
        ring.tokenMetadata.removeEndpoint(ring.partnerAddress);
        ColumnFamilyStore cfs = createTableWithOption();

        assertEquals(1, cfs.keyspace.getReplicationStrategy().getReplicationFactor().allReplicas);
        assertNotSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());
        assertEquals(NEVER, cfs.repairPurgeBound().minCoveredBefore());
    }

    /**
     * A strategy this node does not know may take its replication factor from the ring, as EverywhereStrategy does, so
     * it never counts as one replica in all, even when it tells 1.
     */
    @Test
    public void unknownStrategyNotUnrestricted()
    {
        alterReplication("{'class': '" + UnknownStrategy.class.getName() + "', 'replication_factor': 1}");
        ColumnFamilyStore cfs = createTableWithOption();

        assertEquals(1, cfs.keyspace.getReplicationStrategy().getReplicationFactor().allReplicas);
        assertNotSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());
        assertEquals(NEVER, cfs.repairPurgeBound().minCoveredBefore());
    }

    /**
     * A table of a LocalStrategy keyspace, a system one, can have the option only from a local override over JMX. No
     * repair covers it, so it then purges nothing, although its replication factor is 1.
     */
    @Test
    public void localStrategyNotUnrestricted()
    {
        ColumnFamilyStore cfs = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.BUILT_VIEWS);
        Map<String, String> params = cfs.getCompactionParameters();
        try
        {
            cfs.setCompactionParameters(ImmutableMap.<String, String>builder().putAll(params).put(OPTION, "true").build());

            assertTrue(cfs.onlyPurgeRepairCoveredTombstones());
            assertSame(LocalStrategy.class, cfs.keyspace.getReplicationStrategy().getClass());
            assertEquals(1, cfs.keyspace.getReplicationStrategy().getReplicationFactor().allReplicas);
            assertNotSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());
            assertEquals(NEVER, cfs.repairPurgeBound().minCoveredBefore());
        }
        finally
        {
            cfs.setCompactionParameters(params);
        }
    }

    /**
     * A replication strategy no node ships, which places replicas as SimpleStrategy does.
     */
    public static class UnknownStrategy extends SimpleStrategy
    {
        public UnknownStrategy(String keyspaceName, TokenMetadata tokenMetadata, IEndpointSnitch snitch, Map<String, String> configOptions)
        {
            super(keyspaceName, tokenMetadata, snitch, configOptions);
        }
    }

    @Test
    public void raisingReplicationFactorFromOneRestrictsAtOnce()
    {
        alterReplication("{'class': 'SimpleStrategy', 'replication_factor': 1}");
        ColumnFamilyStore cfs = createTableWithOption();
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        assertSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());

        alterReplication("{'class': 'SimpleStrategy', 'replication_factor': 2}");

        assertEquals(REPAIRED_BEFORE, cfs.repairPurgeBound().coveredBefore(t(15)));
        assertEquals(NEVER, cfs.repairPurgeBound().coveredBefore(t(25)));
    }

    /**
     * Raised again, to replicas that are not those that recorded, the table does not get back the bound computed
     * before: the change of replication alone, with no change to the ring, computes it again.
     */
    @Test
    public void loweringReplicationFactorToOneUnrestrictsAtOnce()
    {
        ring.join("127.0.0.2", 2000);
        ColumnFamilyStore cfs = createTableWithOption();
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        assertEquals(REPAIRED_BEFORE, cfs.repairPurgeBound().coveredBefore(t(15)));
        long ringVersion = ring.tokenMetadata.getRingVersion();

        alterReplication("{'class': 'SimpleStrategy', 'replication_factor': 1}");
        assertSame(RepairPurgeBound.UNRESTRICTED, cfs.repairPurgeBound());

        alterReplication("{'class': 'SimpleStrategy', 'replication_factor': 3}");
        assertEquals(NEVER, cfs.repairPurgeBound().coveredBefore(t(15)));
        assertEquals(ringVersion, ring.tokenMetadata.getRingVersion());
    }

    @Test
    public void optionAcceptedForEveryStrategyWhenFlagOn()
    {
        for (String strategy : ImmutableList.of("SizeTieredCompactionStrategy",
                                                "LeveledCompactionStrategy",
                                                "TimeWindowCompactionStrategy",
                                                "UnifiedCompactionStrategy"))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(strategy, true));
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            assertEquals(strategy, cfs.getCompactionParams().klass().getSimpleName());
            assertTrue(strategy, cfs.onlyPurgeRepairCoveredTombstones());
        }
    }

    @Test
    public void alterRejectedWhenFlagOff() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);

        assertThatThrownBy(() -> alterTableMayThrow("ALTER TABLE %s WITH " + compaction(true)))
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining(FLAG);
        assertFalse(getCurrentColumnFamilyStore().onlyPurgeRepairCoveredTombstones());
    }

    @Test
    public void unrelatedAlterAcceptedWhenFlagOff()
    {
        ColumnFamilyStore cfs = createTableWithOption();
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);

        // does not set the option, so it is not rejected for the option the table already has
        alterTable("ALTER TABLE %s WITH comment = 'unrelated'");

        assertEquals("unrelated", cfs.metadata().params.comment);
        assertTrue(cfs.onlyPurgeRepairCoveredTombstones());
    }

    @Test
    public void schemaWithOptionLoadsWhenFlagOff()
    {
        createTableWithOption();
        DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false);

        // as at a restart: the table is read back from the schema tables
        TableMetadata stored = SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).getTableOrViewNullable(currentTable());
        stored.validate();
        assertEquals("true", stored.params.compaction.options().get(OPTION));

        // as from a peer: a new table carrying the option arrives as schema mutations
        String pushedName = createTableName();
        TableMetadata pushed = CreateTableStatement.parse("CREATE TABLE " + pushedName + " (k int PRIMARY KEY, v int) WITH " + compaction(true),
                                                          KEYSPACE)
                                                   .build();
        SchemaTestUtil.mergeNewTablesLocally(pushed);

        assertTrue(Keyspace.open(KEYSPACE).getColumnFamilyStore(pushedName).onlyPurgeRepairCoveredTombstones());
    }

    @Test
    public void indexStoreDoesNotTouchBaseHistory()
    {
        ColumnFamilyStore cfs = createTableWithOption();
        ColumnFamilyStore index = createIndexStore(cfs);
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        RepairPurgeHistory recorded = cfs.getRepairPurgeHistory();
        assertNotEquals(EMPTY, recorded);

        assertEquals(EMPTY, index.getRepairPurgeHistory());
        index.recordRepairPurgeCoverage(ranges(30, 40), REPAIRED_BEFORE + 1, ring.replicas);

        assertEquals(EMPTY, index.getRepairPurgeHistory());
        assertEquals(recorded, cfs.getRepairPurgeHistory());
        assertEquals(recorded, SystemKeyspace.loadRepairPurgeHistory(cfs.metadata.id));
    }

    @Test
    public void createClearsStaleHistory()
    {
        TableId id = TableId.generate();
        SystemKeyspace.saveRepairPurgeHistory(id, EMPTY, RepairPurgeHistory.add(EMPTY, ranges(10, 20), REPAIRED_BEFORE, ring.replicas));
        assertNotEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH " + compaction(true) + " AND ID = " + id);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(id, cfs.metadata.id);

        assertEquals(EMPTY, cfs.getRepairPurgeHistory());
        assertEquals(NEVER, cfs.repairPurgeBound().coveredBefore(t(15)));
        assertEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
    }

    @Test
    public void startupKeepsHistory()
    {
        ColumnFamilyStore cfs = createTableWithOption();
        TableId id = cfs.metadata.id;
        cfs.recordRepairPurgeCoverage(ranges(10, 20), REPAIRED_BEFORE, ring.replicas);
        RepairPurgeHistory recorded = cfs.getRepairPurgeHistory();

        // opens a new store for the table through the same path as startup, without a schema change
        cfs.keyspace.dropCf(id, false);
        cfs.keyspace.initCf(Schema.instance.getTableMetadataRef(id), true);
        ColumnFamilyStore reopened = cfs.keyspace.getColumnFamilyStore(id);
        assertNotSame(cfs, reopened);

        assertEquals(recorded, reopened.getRepairPurgeHistory());
        assertEquals(REPAIRED_BEFORE, reopened.repairPurgeBound().coveredBefore(t(15)));
    }

    /**
     * The removal is flushed, so that losing the end of the commit log cannot bring the stale history back.
     */
    @Test
    public void createFlushesTheRemoval()
    {
        // the unit tests skip the flushes of system tables
        try (WithProperties properties = new WithProperties().set(UNSAFE_SYSTEM, false))
        {
            TableId id = TableId.generate();
            saveStaleHistory(id);
            // saving it does not flush
            Util.flush(historyStore());
            assertTrue(historyStore().getTracker().getView().getCurrentMemtable().isClean());

            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH ID = " + id);

            assertEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
            assertTrue("the removal is not flushed", historyStore().getTracker().getView().getCurrentMemtable().isClean());
        }
    }

    @Test
    public void createWithoutStaleHistoryOnlyReads()
    {
        // the unit tests skip the flushes of system tables, which would hide a write that is flushed
        try (WithProperties properties = new WithProperties().set(UNSAFE_SYSTEM, false))
        {
            ColumnFamilyStore history = historyStore();
            Util.flush(history);
            int sstables = history.getLiveSSTables().size();

            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");

            assertTrue("something was written", history.getTracker().getView().getCurrentMemtable().isClean());
            assertEquals("something was flushed", sstables, history.getLiveSSTables().size());
        }
    }

    @Test
    public void createdKeyspaceClearsStaleHistory()
    {
        TableId id = TableId.generate();
        saveStaleHistory(id);

        // the keyspace and its table arrive in one schema change, as a schema push can bring them
        String keyspace = createKeyspaceName();
        SchemaTestUtil.announceNewKeyspace(keyspaceWithTable(keyspace, id));

        assertEquals(EMPTY, SystemKeyspace.loadRepairPurgeHistory(id));
        assertEquals(EMPTY, Keyspace.open(keyspace).getColumnFamilyStore(id).getRepairPurgeHistory());
    }

    @Test
    public void keyspaceLoadedAtStartupKeepsHistory()
    {
        TableId id = TableId.generate();
        RepairPurgeHistory recorded = saveStaleHistory(id);

        // at startup the schema is loaded before Keyspace is initialized, and the keyspaces are opened afterwards
        String keyspace = createKeyspaceName();
        Keyspace.unsetInitialized();
        try
        {
            SchemaTestUtil.announceNewKeyspace(keyspaceWithTable(keyspace, id));
        }
        finally
        {
            Keyspace.setInitialized();
        }

        assertEquals(recorded, SystemKeyspace.loadRepairPurgeHistory(id));
        assertEquals(recorded, Keyspace.open(keyspace).getColumnFamilyStore(id).getRepairPurgeHistory());
    }
}
