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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A read repair of a projection of a view in DSE's format sends a required cell that differs on the replica, which
 * the read queries, and doesn't send one that is equal.
 */
public class DseFormatViewReadRepairTest extends TestBaseImpl
{
    @Test
    public void testReadRepairOfRequiredCells() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("materialized_views_enabled", true))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, a int, PRIMARY KEY (k, c)) " +
                                              "WITH read_repair = 'BLOCKING'"));
            cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %s.mv AS SELECT k, c, v, a FROM %<s.t " +
                                               "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY " +
                                               "(v, k, c) WITH read_repair = 'BLOCKING'", KEYSPACE));
            cluster.get(1).runOnInstance(() -> DseFormatViews.toDseFormat(KEYSPACE, "mv"));
            Util.spinAssertEquals(true,
                                  () -> cluster.get(2).callOnInstance(() -> Schema.instance.getView(KEYSPACE, "mv")
                                                                                           .isDseFormat()),
                                  60);

            // the same .v on both, a differs
            writeView(cluster.get(1), 1, 10, 1, 10);
            writeView(cluster.get(2), 1, 10, 2, 20);
            // a is the same on both, .v differs
            writeView(cluster.get(1), 2, 10, 3, 10);
            writeView(cluster.get(2), 2, 30, 3, 10);
            for (IInvokableInstance node : cluster)
                node.flush(KEYSPACE);
            Set<String> before = sstables(cluster.get(1));

            assertRows(cluster.coordinator(2)
                              .execute(withKeyspace("SELECT a FROM %s.mv WHERE v = 1"), ConsistencyLevel.ALL),
                       row(2));
            assertRows(cluster.coordinator(2)
                              .execute(withKeyspace("SELECT a FROM %s.mv WHERE v = 2"), ConsistencyLevel.ALL),
                       row(3));
            cluster.get(1).flush(KEYSPACE);
            assertThat(repairedCells(cluster.get(1), before)).containsExactlyInAnyOrder("1 a@20", "2 .v@30");
        }
    }

    private static void writeView(IInvokableInstance node, int v, long hiddenTimestamp, int a, long aTimestamp)
    {
        node.runOnInstance(() -> {
            TableMetadata view = Schema.instance.getTableMetadata(KEYSPACE, "mv");
            Row.Builder row = BTreeRow.unsortedBuilder();
            row.newRow(Clustering.make(Int32Type.instance.decompose(1), Int32Type.instance.decompose(1)));
            row.addPrimaryKeyLivenessInfo(LivenessInfo.create(10, FBUtilities.nowInSeconds()));
            row.addCell(BufferCell.live(view.getColumn(ColumnIdentifier.getInterned(".v", true)), hiddenTimestamp,
                                        ByteBufferUtil.EMPTY_BYTE_BUFFER));
            row.addCell(BufferCell.live(view.getColumn(ColumnIdentifier.getInterned("a", true)), aTimestamp,
                                        Int32Type.instance.decompose(a)));
            DecoratedKey key = view.partitioner.decorateKey(Int32Type.instance.decompose(v));
            new Mutation(PartitionUpdate.singleRowUpdate(view, key, row.build())).apply();
        });
    }

    private static Set<String> sstables(IInvokableInstance node)
    {
        return node.callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("mv").getLiveSSTables()
                                                 .stream().map(sstable -> sstable.descriptor.toString())
                                                          .collect(Collectors.toSet()));
    }

    // the cells of the sstables of the view not in before: what the repairs wrote
    private static List<String> repairedCells(IInvokableInstance node, Set<String> before)
    {
        return node.callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("mv");
            List<String> cells = new ArrayList<>();
            for (SSTableReader sstable : cfs.getLiveSSTables())
            {
                if (before.contains(sstable.descriptor.toString()))
                    continue;
                try (ISSTableScanner scanner = sstable.getScanner())
                {
                    while (scanner.hasNext())
                    {
                        try (UnfilteredRowIterator partition = scanner.next())
                        {
                            int v = Int32Type.instance.compose(partition.partitionKey().getKey());
                            while (partition.hasNext())
                            {
                                for (Cell<?> cell : ((Row) partition.next()).cells())
                                    cells.add(v + " " + cell.column().name + '@' + cell.timestamp());
                            }
                        }
                    }
                }
            }
            return cells;
        });
    }
}
