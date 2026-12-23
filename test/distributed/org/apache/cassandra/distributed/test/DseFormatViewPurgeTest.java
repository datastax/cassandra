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

package org.apache.cassandra.distributed.test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.COMPACTION_HISTORY_ENABLED;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * A replica of a view in DSE's format that missed view updates gets them from a read repair without the view's required
 * cell, and compacts the repair's sstable alone after a TTL in it has passed. In a DSE mode, as on DSE, the compaction
 * drops the repaired row whole and the older values come back on that replica; outside the DSE modes (here UPGRADING
 * and NONE) it keeps the repaired tombstones and live cells.
 */
public class DseFormatViewPurgeTest extends TestBaseImpl
{
    private static final int TTL = 10;
    private static final StorageCompatibilityMode[] MODES =
        { StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE };

    @Test
    public void testReadRepairFragments() throws Throwable
    {
        // the history table has DSE's columns in the DSE modes
        try (WithProperties properties = new WithProperties().set(COMPACTION_HISTORY_ENABLED, false);
             Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("materialized_views_enabled", true)
                                                                       .set("hinted_handoff_enabled", false))
                                           .start()))
        {
            for (String table : new String[]{ "t", "t2" })
            {
                cluster.schemaChange(String.format("CREATE TABLE %s.%s (k int, c int, v int, a int, b int, " +
                                                   "PRIMARY KEY (k, c)) WITH compaction = {'class': " +
                                                   "'SizeTieredCompactionStrategy'}", KEYSPACE, table));
                cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %1$s.%2$s_mv AS " +
                                                   "SELECT k, c, v, a, b FROM %1$s.%2$s " +
                                                   "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL " +
                                                   "PRIMARY KEY (k, c, v) " +
                                                   "WITH compaction = {'class': 'SizeTieredCompactionStrategy'}%3$s",
                                                   KEYSPACE,
                                                   table,
                                                   table.equals("t2") ? " AND gc_grace_seconds = 0" : ""));
            }
            cluster.get(1).runOnInstance(() -> {
                DseFormatViews.toDseFormat(KEYSPACE, "t_mv");
                DseFormatViews.toDseFormat(KEYSPACE, "t2_mv");
            });
            for (IInvokableInstance node : cluster)
            {
                Util.spinAssertEquals(true,
                                      () -> node.callOnInstance(() -> Schema.instance.getView(KEYSPACE, "t2_mv")
                                                                                     .isDseFormat()),
                                      60);
                node.runOnInstance(() -> {
                    Keyspace.open(KEYSPACE).getColumnFamilyStore("t_mv").disableAutoCompaction();
                    Keyspace.open(KEYSPACE).getColumnFamilyStore("t2_mv").disableAutoCompaction();
                });
            }

            // the deletion of a and an update of b with a TTL, which the second replica misses, also from the view
            // batchlog
            for (int k = 0; k < MODES.length; k++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v, a, b) VALUES (?, 1, 1, 1, 1)"),
                                               ConsistencyLevel.ALL, k);
                for (IInvokableInstance node : cluster)
                    node.flush(KEYSPACE);
                IMessageFilters.Filter missed = cluster.filters().verbs(Verb.MUTATION_REQ.id).to(2).drop();
                cluster.coordinator(1)
                       .execute(withKeyspace("DELETE a FROM %s.t WHERE k = ? AND c = 1"), ConsistencyLevel.ONE, k);
                cluster.coordinator(1)
                       .execute(withKeyspace("UPDATE %s.t USING TTL " + TTL + " SET b = 2 WHERE k = ? AND c = 1"),
                                ConsistencyLevel.ONE, k);
                long expired = System.currentTimeMillis() + (TTL + 2) * 1000L;
                Set<String> before = sstables(cluster.get(2), "t_mv");
                assertRows(cluster.coordinator(1)
                                  .execute(withKeyspace("SELECT a, b FROM %s.t_mv WHERE k = ? AND c = 1 AND v = 1"),
                                           ConsistencyLevel.ALL,
                                           k),
                           row(null, 2));
                cluster.get(2).flush(KEYSPACE);
                Thread.sleep(Math.max(0, expired - System.currentTimeMillis()));
                compactAlone(cluster.get(2), "t_mv", before, MODES[k]);
                Object[] expected = MODES[k] == StorageCompatibilityMode.DSE_6_8 ? row(1, 1) : row(null, null);
                assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT a, b FROM %s.t_mv WHERE k = ?"), k),
                           expected);
                missed.off();
            }

            // a live update of a and a cell of b with a TTL older than the view row, which the second replica misses
            for (int k = 0; k < MODES.length; k++)
            {
                AtomicInteger dropped = new AtomicInteger();
                IMessageFilters.Filter missed = cluster.filters().verbs(Verb.MUTATION_REQ.id).to(2)
                                                       .messagesMatching((from, to, message) -> {
                    dropped.incrementAndGet();
                    return true;
                }).drop();
                cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t2 USING TTL " + TTL + " AND TIMESTAMP 1 " +
                                                            "SET b = 5 WHERE k = ? AND c = 1"),
                                               ConsistencyLevel.ONE,
                                               k);
                long expired = System.currentTimeMillis() + (TTL + 2) * 1000L;
                // the mutation to the second replica can still be on its way when the write returns
                Util.spinAssertEquals(true, () -> dropped.get() > 0, 30);
                missed.off();
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t2 (k, c, v, a) VALUES (?, 1, 1, 1) " +
                                                            "USING TIMESTAMP 10"),
                                               ConsistencyLevel.ALL,
                                               k);
                for (IInvokableInstance node : cluster)
                    node.flush(KEYSPACE);
                missed = cluster.filters().verbs(Verb.MUTATION_REQ.id).to(2).drop();
                cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t2 USING TIMESTAMP 20 SET a = 2 " +
                                                            "WHERE k = ? AND c = 1"),
                                               ConsistencyLevel.ONE,
                                               k);
                Set<String> before = sstables(cluster.get(2), "t2_mv");
                assertRows(cluster.coordinator(1)
                                  .execute(withKeyspace("SELECT a, b FROM %s.t2_mv WHERE k = ? AND c = 1 AND v = 1"),
                                           ConsistencyLevel.ALL,
                                           k),
                           row(2, 5));
                cluster.get(2).flush(KEYSPACE);
                Thread.sleep(Math.max(0, expired - System.currentTimeMillis()));
                compactAlone(cluster.get(2), "t2_mv", before, MODES[k]);
                Object[] expected = MODES[k] == StorageCompatibilityMode.DSE_6_8 ? row(1, null) : row(2, null);
                assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT a, b FROM %s.t2_mv WHERE k = ?"), k),
                           expected);
                missed.off();
            }
        }
    }

    private static Set<String> sstables(IInvokableInstance node, String view)
    {
        return node.callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(view).getLiveSSTables()
                                                 .stream().map(sstable -> sstable.descriptor.toString())
                                                          .collect(Collectors.toSet()));
    }

    // compacts the sstables of the view not in before, in the mode
    private static void compactAlone(IInvokableInstance node, String view, Set<String> before,
                                     StorageCompatibilityMode mode)
    {
        String modeName = mode.name();
        node.runOnInstance(() -> {
            StorageCompatibilityMode previous = DatabaseDescriptor.getStorageCompatibilityMode();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.valueOf(modeName));
            try
            {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(view);
                Set<Descriptor> added = new HashSet<>();
                cfs.getLiveSSTables().forEach(sstable -> {
                    if (!before.contains(sstable.descriptor.toString()))
                        added.add(sstable.descriptor);
                });
                long gcBefore = cfs.gcBefore(FBUtilities.nowInSeconds());
                CompactionManager.instance.submitUserDefined(cfs, added, gcBefore).get();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
            finally
            {
                DatabaseDescriptor.setStorageCompatibilityMode(previous);
            }
        });
    }
}
