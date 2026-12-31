/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.db.partitions;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionInfo;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.MutableDeletionInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertEquals;

/// [TriePartitionUpdate#deletionInfo] must give what the b-tree update that the trie update was made from gives: the
/// partition deletion and the range tombstones. The deletion branch of the trie also has the deletions of the rows
/// and of their complex columns, which are neither, including when a range tombstone covers the row.
public class TriePartitionUpdateDeletionInfoTest
{
    /// The deletion time of the range tombstones of the examples, unless another is given.
    private static final DeletionTime RANGE_DELETION = DeletionTime.build(100, 1000);

    /// `pk int, ck int, c set<int>, s set<int> static`
    private static TableMetadata metadata;
    private static ColumnMetadata c;
    private static ColumnMetadata s;
    private static DecoratedKey key;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        metadata = TableMetadata.builder("ks", "tbl")
                                .addPartitionKeyColumn("pk", Int32Type.instance)
                                .addClusteringColumn("ck", Int32Type.instance)
                                .addRegularColumn("c", SetType.getInstance(Int32Type.instance, true))
                                .addStaticColumn("s", SetType.getInstance(Int32Type.instance, true))
                                .build();
        c = metadata.getColumn(bytes("c"));
        s = metadata.getColumn(bytes("s"));
        key = metadata.partitioner.decorateKey(bytes(1));
    }

    /// A row inside a range tombstone that keeps the deletion of a complex column, as that deletion is newer than the
    /// range tombstone.
    @Test
    public void testComplexDeletionInsideRangeTombstone()
    {
        RangeTombstone range = range(inclusiveStart(1), exclusiveEnd(5));
        check(update(range, row(2, null, DeletionTime.build(200, 1000))), deletionInfo(range), true);
    }

    /// As above, where the deletion of the column has the timestamp of the range tombstone and a later local deletion
    /// time, with which it also supersedes the range tombstone.
    @Test
    public void testComplexDeletionWithLaterLocalDeletionTimeInsideRangeTombstone()
    {
        RangeTombstone range = range(inclusiveStart(1), exclusiveEnd(5));
        check(update(range, row(2, null, DeletionTime.build(100, 1001))), deletionInfo(range), true);
    }

    /// A row whose complex deletion is shadowed by the range tombstone has nothing left in the deletion branch.
    @Test
    public void testComplexDeletionShadowedByRangeTombstone()
    {
        RangeTombstone range = range(inclusiveStart(1), exclusiveEnd(5));
        check(update(range, row(2, null, DeletionTime.build(50, 1000))), deletionInfo(range), false);
        check(update(range, row(2, null, RANGE_DELETION)), deletionInfo(range), false);
    }

    /// A deleted row inside a range tombstone does not end the range tombstone before the row to start it again after
    /// it, whether the row deletion is newer than the range tombstone, shadowed by it or the same.
    @Test
    public void testRowDeletionInsideRangeTombstone()
    {
        RangeTombstone range = range(inclusiveStart(1), exclusiveEnd(5));
        check(update(range, row(2, DeletionTime.build(200, 1000), null)), deletionInfo(range), true);
        check(update(range, row(2, DeletionTime.build(100, 1001), null)), deletionInfo(range), true);
        check(update(range, row(2, DeletionTime.build(50, 1000), null)), deletionInfo(range), false);
        check(update(range, row(2, RANGE_DELETION, null)), deletionInfo(range), false);
    }

    /// A complex deletion inside a row deletion inside a range tombstone.
    @Test
    public void testComplexDeletionInsideRowDeletionInsideRangeTombstone()
    {
        RangeTombstone range = range(inclusiveStart(1), exclusiveEnd(5));
        // Each is newer than the one around it.
        check(update(range, row(2, DeletionTime.build(200, 1000), DeletionTime.build(300, 1000))), deletionInfo(range), true);
        // The row deletion is shadowed by the range tombstone, and the complex deletion is not.
        check(update(range, row(2, DeletionTime.build(50, 1000), DeletionTime.build(300, 1000))), deletionInfo(range), true);
        // The complex deletion is shadowed by the row deletion.
        check(update(range, row(2, DeletionTime.build(200, 1000), DeletionTime.build(150, 1000))), deletionInfo(range), true);
    }

    /// The deletions of rows and of their columns that no range tombstone covers are not taken for one.
    @Test
    public void testDeletionsOutsideRangeTombstones()
    {
        check(update(null, row(2, null, DeletionTime.build(200, 1000))), deletionInfo(), false);
        check(update(null, row(2, DeletionTime.build(200, 1000), null)), deletionInfo(), false);
        check(update(null, row(2, DeletionTime.build(200, 1000), DeletionTime.build(300, 1000))), deletionInfo(), false);

        // A row before the range tombstone and one after it.
        RangeTombstone range = range(inclusiveStart(3), inclusiveEnd(5));
        check(update(range, row(2, null, DeletionTime.build(200, 1000)), row(6, DeletionTime.build(50, 1000), DeletionTime.build(60, 1000))),
              deletionInfo(range),
              false);
    }

    /// Range tombstones that start or end at a row with a complex deletion. With an inclusive bound the row is inside
    /// the range tombstone, and with an exclusive one it is next to it.
    @Test
    public void testRangeTombstoneBoundsAtRowWithComplexDeletion()
    {
        Row row = row(2, null, DeletionTime.build(200, 1000));
        for (RangeTombstone range : new RangeTombstone[]{ range(inclusiveStart(2), exclusiveEnd(5)),
                                                          range(inclusiveStart(1), inclusiveEnd(2)),
                                                          range(inclusiveStart(2), inclusiveEnd(2)),
                                                          range(ClusteringBound.BOTTOM, inclusiveEnd(2)),
                                                          range(inclusiveStart(2), ClusteringBound.TOP),
                                                          range(ClusteringBound.BOTTOM, ClusteringBound.TOP) })
            check(update(range, row), deletionInfo(range), true);

        for (RangeTombstone range : new RangeTombstone[]{ range(exclusiveStart(2), exclusiveEnd(5)),
                                                          range(inclusiveStart(1), exclusiveEnd(2)),
                                                          range(exclusiveStart(2), ClusteringBound.TOP),
                                                          range(ClusteringBound.BOTTOM, exclusiveEnd(2)) })
            check(update(range, row), deletionInfo(range), false);
    }

    /// Two range tombstones that meet at a row with a complex deletion, which is in the later or in the earlier one.
    @Test
    public void testRangeTombstonesMeetingAtRowWithComplexDeletion()
    {
        Row row = row(2, null, DeletionTime.build(200, 1000));
        DeletionTime earlierDeletion = DeletionTime.build(90, 1000);

        RangeTombstone before = range(inclusiveStart(1), exclusiveEnd(2), earlierDeletion);
        RangeTombstone from = range(inclusiveStart(2), exclusiveEnd(5));
        PartitionUpdate.Builder builder = builder();
        builder.add(before);
        builder.add(from);
        builder.add(row);
        check(builder.build(), deletionInfo(before, from), true);

        RangeTombstone to = range(inclusiveStart(1), inclusiveEnd(2), earlierDeletion);
        RangeTombstone after = range(exclusiveStart(2), exclusiveEnd(5));
        builder = builder();
        builder.add(to);
        builder.add(after);
        builder.add(row);
        check(builder.build(), deletionInfo(to, after), true);
    }

    /// No range tombstone covers the static row, and its complex deletion is not one either.
    @Test
    public void testStaticRowWithComplexDeletionAndRangeTombstone()
    {
        RangeTombstone range = range(ClusteringBound.BOTTOM, exclusiveEnd(5));
        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(Clustering.STATIC_CLUSTERING);
        rb.addComplexDeletion(s, DeletionTime.build(200, 1000));
        Row staticRow = rb.build();
        check(update(range, staticRow), deletionInfo(range), false);
        check(update(range, staticRow, row(2, null, DeletionTime.build(200, 1000))), deletionInfo(range), true);

        // With a partition deletion below all of them.
        DeletionTime partitionDeletion = DeletionTime.build(90, 1000);
        PartitionUpdate.Builder builder = builder();
        builder.addPartitionDeletion(partitionDeletion);
        builder.add(range);
        builder.add(staticRow);
        builder.add(row(2, null, DeletionTime.build(200, 1000)));
        MutableDeletionInfo expected = deletionInfo(range);
        expected.add(partitionDeletion);
        check(builder.build(), expected, true);
    }

    /// When the timestamps of an update are replaced, as Paxos does, its deletions all get the same one. The ones in a
    /// row inside a range tombstone then differ from the range tombstone by their local deletion times, or not at all.
    @Test
    public void testDeletionsInsideRangeTombstoneWithUpdatedTimestamps()
    {
        RangeTombstone range = range(inclusiveStart(1), exclusiveEnd(5));
        DeletionInfo expected = deletionInfo(range(inclusiveStart(1), exclusiveEnd(5), DeletionTime.build(499, 1000)));
        for (long localDeletionTime : new long[]{ 1000, 1001 })
        {
            PartitionUpdate update = update(range, row(2, DeletionTime.build(200, localDeletionTime), DeletionTime.build(300, localDeletionTime + 1)));
            assertEquals(expected, update.withUpdatedTimestamps(500).deletionInfo());
            assertEquals(expected, TriePartitionUpdate.asTrieUpdate(update).withUpdatedTimestamps(500).deletionInfo());
        }
    }

    /// Whether the update presents a row that has a row deletion or a complex deletion between the two bounds of a
    /// range tombstone.
    private static boolean hasRowDeletionInsideRangeTombstone(PartitionUpdate update)
    {
        boolean open = false;
        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            while (iterator.hasNext())
            {
                Unfiltered unfiltered = iterator.next();
                if (unfiltered.isRangeTombstoneMarker())
                    open = ((RangeTombstoneMarker) unfiltered).isOpen(false);
                else if (open && (!((Row) unfiltered).deletion().isLive() || ((Row) unfiltered).hasComplexDeletion()))
                    return true;
            }
        }
        return false;
    }

    private static PartitionUpdate.Builder builder()
    {
        return BTreePartitionUpdate.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 4);
    }

    /// A b-tree update with the given range tombstone, if not null, and rows.
    private static PartitionUpdate update(RangeTombstone range, Row... rows)
    {
        PartitionUpdate.Builder builder = builder();
        if (range != null)
            builder.add(range);
        for (Row row : rows)
            builder.add(row);
        return builder.build();
    }

    /// A row with nothing but the given deletions of the row and of its complex column, either of which may be null.
    private static Row row(int ck, DeletionTime rowDeletion, DeletionTime complexDeletion)
    {
        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(Clustering.make(bytes(ck)));
        if (rowDeletion != null)
            rb.addRowDeletion(Row.Deletion.regular(rowDeletion));
        if (complexDeletion != null)
            rb.addComplexDeletion(c, complexDeletion);
        return rb.build();
    }

    private static ClusteringBound<?> inclusiveStart(int ck)
    {
        return ClusteringBound.inclusiveStartOf(Clustering.make(bytes(ck)));
    }

    private static ClusteringBound<?> exclusiveStart(int ck)
    {
        return ClusteringBound.exclusiveStartOf(Clustering.make(bytes(ck)));
    }

    private static ClusteringBound<?> inclusiveEnd(int ck)
    {
        return ClusteringBound.inclusiveEndOf(Clustering.make(bytes(ck)));
    }

    private static ClusteringBound<?> exclusiveEnd(int ck)
    {
        return ClusteringBound.exclusiveEndOf(Clustering.make(bytes(ck)));
    }

    private static RangeTombstone range(ClusteringBound<?> start, ClusteringBound<?> end)
    {
        return range(start, end, RANGE_DELETION);
    }

    private static RangeTombstone range(ClusteringBound<?> start, ClusteringBound<?> end, DeletionTime deletion)
    {
        return new RangeTombstone(Slice.make(start, end), deletion);
    }

    /// A deletion info with the given range tombstones and no partition deletion.
    private static MutableDeletionInfo deletionInfo(RangeTombstone... ranges)
    {
        MutableDeletionInfo info = MutableDeletionInfo.live();
        for (RangeTombstone range : ranges)
            info.add(range, metadata.comparator);
        return info;
    }

    /// Checks that the given b-tree update has the given deletion info, and that so do its trie forms.
    ///
    /// @param insideRangeTombstone whether the trie form is to have a row with a deletion of its own inside a range
    ///                             tombstone, i.e. markers of both in its deletion branch, one inside the other
    private static void check(PartitionUpdate update, DeletionInfo expected, boolean insideRangeTombstone)
    {
        assertEquals(update.toString(), expected, update.deletionInfo());
        assertEquals(update.toString(), insideRangeTombstone, hasRowDeletionInsideRangeTombstone(TriePartitionUpdate.asTrieUpdate(update)));
        checkTrieForms(update, expected);
    }

    /// Checks that the trie form of the given b-tree update has the given deletion info: the same one that
    /// the unfiltered iterator presents. The earlier stages of the trie update must give the same.
    private static void checkTrieForms(PartitionUpdate update, DeletionInfo expected)
    {
        String message = update.toString();
        TriePartitionUpdate trieUpdate = TriePartitionUpdate.asTrieUpdate(update);
        assertEquals(message, expected, trieUpdate.deletionInfo());
        assertEquals(message, expected, deletionInfoOfIterator(trieUpdate));

        // In stage 3 the deletion branch has the deletion of a row as a point and nothing below it, and stage 2 has
        // no deletion branch.
        assertEquals(message, expected, TriePartitionUpdateStage3.asTrieUpdate(update).deletionInfo());
        assertEquals(message, expected, TriePartitionUpdateStage2.asTrieUpdate(update).deletionInfo());
    }

    /// The deletion info that the update's unfiltered iterator presents: the range tombstones that its markers bound.
    private static DeletionInfo deletionInfoOfIterator(PartitionUpdate update)
    {
        MutableDeletionInfo.Builder builder = MutableDeletionInfo.builder(update.partitionLevelDeletion(), update.metadata().comparator, false);
        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            while (iterator.hasNext())
            {
                Unfiltered unfiltered = iterator.next();
                if (unfiltered.isRangeTombstoneMarker())
                    builder.add((RangeTombstoneMarker) unfiltered);
            }
        }
        return builder.build();
    }
}
