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

package org.apache.cassandra.db.rows;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;

public class TrieColumnFilterDroppedColumnTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private final TableMetadata complexMetadata = TableMetadata.builder("", "")
                                                               .addPartitionKeyColumn("pk", Int32Type.instance)
                                                               .addClusteringColumn("ck", Int32Type.instance)
                                                               .addRegularColumn("m", MapType.getInstance(Int32Type.instance, UTF8Type.instance, true))
                                                               .build();

    /// A complex deletion at the time its column was dropped is left out, like cells of that time and as `BTreeRow` does.
    @Test
    public void testFilterDropsComplexDeletionAtDropTime()
    {
        ColumnMetadata m = complexMetadata.getColumn(ByteBufferUtil.bytes("m"));
        long droppedTime = 100;
        TableMetadata reAdded = complexMetadata.unbuild().recordColumnDrop(m, droppedTime).build();
        long now = FBUtilities.nowInSeconds();

        for (long deletionTime = droppedTime - 1; deletionTime <= droppedTime + 1; ++deletionTime)
        {
            Row.Builder builder = TrieBackedRow.builder(complexMetadata.regularColumns());
            builder.newRow(Util.clustering(complexMetadata.comparator, 1));
            builder.addPrimaryKeyLivenessInfo(LivenessInfo.create(200, now));
            builder.addComplexDeletion(m, DeletionTime.build(deletionTime, now));
            builder.addCell(BufferCell.live(m, 200, ByteBufferUtil.bytes("x"), CellPath.create(ByteBufferUtil.bytes(1))));
            Row row = builder.build();

            ColumnFilter filter = ColumnFilter.all(reAdded);
            ComplexColumnData filtered = row.filter(filter, reAdded).getComplexColumnData(m);
            assertEquals(deletionTime <= droppedTime, filtered.complexDeletion().isLive());
            assertEquals(1, filtered.cellsCount());
            assertEquals(BTreeRow.asBTreeRow(row).filter(filter, reAdded).getComplexColumnData(m).complexDeletion().markedForDeleteAt(),
                         filtered.complexDeletion().markedForDeleteAt());
        }
    }
}
