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


package org.apache.cassandra.db.partitions;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;

import com.google.common.base.Predicates;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIteratorSerializer;
import org.apache.cassandra.db.tries.BasicCursorWalks;
import org.apache.cassandra.db.tries.BasicCursorWalks.Step;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrieWriter;
import org.apache.cassandra.db.tries.TrieUtil;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/// Tests that [PartitionUpdateTrieView] presents the same trie as the conversion of the update to trie form.
@RunWith(Parameterized.class)
public class PartitionUpdateTrieViewTest
{
    private static final long NOW = 1_000_000;
    private static final int ITERATIONS = 3000;

    @Parameterized.Parameter(0)
    public PartitionUpdate.Factory factory;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object[]> factories()
    {
        return Arrays.asList(new Object[] { BTreePartitionUpdate.FACTORY },
                             new Object[] { TriePartitionUpdateStage2.FACTORY });
    }

    static TableMetadata metadata;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        metadata = TableMetadata.builder("ks", "tbl")
                                .addPartitionKeyColumn("pk", Int32Type.instance)
                                .addClusteringColumn("ck1", Int32Type.instance)
                                .addClusteringColumn("ck2", Int32Type.instance)
                                .addRegularColumn("r1", Int32Type.instance)
                                .addRegularColumn("r2", UTF8Type.instance)
                                .addRegularColumn("c1", SetType.getInstance(Int32Type.instance, true))
                                .addRegularColumn("c2", SetType.getInstance(Int32Type.instance, true))
                                .addStaticColumn("s1", Int32Type.instance)
                                .addStaticColumn("ss", SetType.getInstance(Int32Type.instance, true))
                                .build();
        // Note: RandomPartitionUpdates expects this layout (see RandomPartitionUpdates.TABLE_COLUMNS).
    }

    /// Random updates where deletions may have the same deletion times. In such cases the kinds of the deletions
    /// can differ, which the comparison ignores.
    @Test
    public void testRandomUpdates()
    {
        testRandomUpdates(new Random(1), false);
    }

    /// Random updates where all deletion times are distinct. The deletion kinds must match.
    @Test
    public void testRandomUpdatesDistinctDeletions()
    {
        testRandomUpdates(new Random(2), true);
    }

    private void testRandomUpdates(Random rand, boolean distinctDeletions)
    {
        for (int i = 0; i < ITERATIONS; ++i)
        {
            RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, factory, rand, distinctDeletions);
            PartitionUpdate update = generator.update();
            compare(update, true);
            compareWritten(update);
        }
    }

    @Test
    public void testExamples()
    {
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, factory, new Random(3), true);
        DecoratedKey key = g.key(1);
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));

        // A row with a complex deletion inside a range tombstone inside a partition deletion.
        PartitionUpdate.Builder builder = factory.builder(metadata, key, metadata.regularAndStaticColumns(), 4);
        builder.addPartitionDeletion(DeletionTime.build(10, NOW));
        builder.add(new RangeTombstone(Slice.make(ClusteringBound.inclusiveStartOf(g.clustering(1)),
                                                  ClusteringBound.inclusiveEndOf(g.clustering(5))),
                                       DeletionTime.build(20, NOW)));
        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(g.clustering(3, 3));
        rb.addRowDeletion(Row.Deletion.regular(DeletionTime.build(25, NOW)));
        rb.addCell(BufferCell.live(r1, 30, ByteBufferUtil.bytes(1)));
        rb.addComplexDeletion(c1, DeletionTime.build(28, NOW));
        rb.addCell(BufferCell.live(c1, 29, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(ByteBufferUtil.bytes(1))));
        rb.addCell(BufferCell.live(c1, 27, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(ByteBufferUtil.bytes(2))));
        builder.add(rb.build());
        PartitionUpdate update = builder.build();
        compare(update, true);
    }

    /// Updates that the factories make without collecting statistics (the b-tree factory gives a partition deletion
    /// and a single row `EncodingStats.NO_STATS`) can still have deletions, and the view must root a deletion branch
    /// for them.
    @Test
    public void testUpdatesWithoutCollectedStats()
    {
        for (PartitionUpdate update : updatesWithoutCollectedStats(metadata, factory))
            compare(update, true);
    }

    /// Once serialized and deserialized (by another node, commit log replay, hints or the batchlog), updates made without
    /// collecting statistics carry a copy of `EncodingStats.NO_STATS` rather than the constant itself.
    @Test
    public void testDeserializedUpdatesWithoutCollectedStats() throws IOException
    {
        for (PartitionUpdate update : updatesWithoutCollectedStats(metadata, factory))
        {
            PartitionUpdate deserialized = roundTrip(update, factory);
            compare(deserialized, true);
        }
    }

    /// A partition deletion, a row deletion and a complex deletion in updates that the factory makes without collecting
    /// statistics (the b-tree factory gives all of them `EncodingStats.NO_STATS`, the stage 2 factory the first).
    static List<PartitionUpdate> updatesWithoutCollectedStats(TableMetadata metadata, PartitionUpdate.Factory factory)
    {
        RandomPartitionUpdates g = new RandomPartitionUpdates(metadata, factory, new Random(4), true);
        DecoratedKey key = g.key(1);
        ColumnMetadata r1 = metadata.getColumn(ByteBufferUtil.bytes("r1"));
        ColumnMetadata c1 = metadata.getColumn(ByteBufferUtil.bytes("c1"));
        List<PartitionUpdate> updates = new ArrayList<>();

        updates.add(factory.fullPartitionDelete(metadata, key, 10, NOW));

        Row.Builder rb = BTreeRow.sortedBuilder();
        rb.newRow(g.clustering(1, 2));
        rb.addRowDeletion(Row.Deletion.regular(DeletionTime.build(20, NOW)));
        updates.add(factory.singleRowUpdate(metadata, key, rb.build()));

        rb = BTreeRow.sortedBuilder();
        rb.newRow(g.clustering(1, 3));
        rb.addCell(BufferCell.live(r1, 30, ByteBufferUtil.bytes(1)));
        rb.addComplexDeletion(c1, DeletionTime.build(28, NOW));
        updates.add(factory.singleRowUpdate(metadata, key, rb.build()));
        return updates;
    }

    /// Serializes the update in the b-tree encoding and deserializes it with the given factory, as
    /// `PartitionUpdate.serializer` does with the table's factory.
    static PartitionUpdate roundTrip(PartitionUpdate update, PartitionUpdate.Factory factory) throws IOException
    {
        int version = MessagingService.current_version;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            try (UnfilteredRowIterator iterator = update.unfilteredIterator())
            {
                UnfilteredRowIteratorSerializer.serializer.serialize(iterator, null, out, version, update.rowCount());
            }
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false);
                 UnfilteredRowIterator iterator = UnfilteredRowIteratorSerializer.serializer.deserialize(in, version, update.metadata(), null, DeserializationHelper.Flag.LOCAL))
            {
                return factory.fromIterator(iterator);
            }
        }
    }

    /// Random updates that also have cell tombstones and expiring cells and liveness. The view takes these as possible
    /// deletions, and can root deletion branches and place row markers for them that the conversion does not; leaving
    /// these out, the two must present the same.
    @Test
    public void testRandomUpdatesWithExpiringCellsAndTombstones()
    {
        Random rand = new Random(5);
        for (int i = 0; i < ITERATIONS; ++i)
        {
            RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, factory, rand, true, true);
            PartitionUpdate update = generator.update();
            List<Step> expected = filterOutUnproductive(BasicCursorWalks.walk(TriePartitionUpdate.asMergableTrie(update).basicCursor()), false);
            List<Step> actual = filterOutUnproductive(BasicCursorWalks.walk(PartitionUpdateTrieView.of(update).basicCursor()), false);
            assertEquals(String.format("Mismatch for %s:\nexpected\n%s\nactual\n%s", update, toString(expected), toString(actual)),
                         expected, actual);
            // The on-disk writers leave the same out when they are told what makes no sense without children.
            compareWrittenWithoutUnproductive(update, expected);
        }
    }

    private void compare(PartitionUpdate update, boolean checkKinds)
    {
        List<Step> expected = BasicCursorWalks.walk(TriePartitionUpdate.asMergableTrie(update).basicCursor());
        List<Step> actual = filterOutUnproductive(BasicCursorWalks.walk(PartitionUpdateTrieView.of(update).basicCursor()));
        String message = String.format("Mismatch for %s:\nexpected\n%s\nactual\n%s",
                                       update, toString(expected), toString(actual));
        assertEquals(message, expected, actual);
        if (checkKinds)
        {
            for (int i = 0; i < expected.size(); ++i)
            {
                TrieTombstoneMarker e = (TrieTombstoneMarker) expected.get(i).deletion;
                TrieTombstoneMarker a = (TrieTombstoneMarker) actual.get(i).deletion;
                if (e != null && (kind(e.leftDeletion()) != kind(a.leftDeletion()) ||
                                  kind(e.rightDeletion()) != kind(a.rightDeletion())))
                    fail("Kind mismatch at " + expected.get(i) + "\n" + message);
            }
        }

        // Taking multiple steps must give the same positions.
        assertEquals(message, actual, filterOutUnproductive(BasicCursorWalks.walkMultiple(PartitionUpdateTrieView.of(update).basicCursor())));
    }

    /// The view written in the on-disk trie format must read back with the content of the conversion.
    private void compareWritten(PartitionUpdate update)
    {
        compareWritten(update, TrieUtil.IMMEDIATE_FORWARD);
        compareWritten(update, TrieUtil.pageAwareForward(64));
        // Here the view has nothing but markers to tell it from the conversion, which the writers can leave out.
        compareWrittenWithoutUnproductive(update, BasicCursorWalks.walk(TriePartitionUpdate.asMergableTrie(update).basicCursor()));
    }

    /// The view written in the on-disk trie format by a writer that is told which content makes no sense without
    /// children must read back as the given walk, with nothing left of what the in-memory tries drop.
    private void compareWrittenWithoutUnproductive(PartitionUpdate update, List<Step> expected)
    {
        for (TrieUtil.OnDiskWriterKind kind : new TrieUtil.OnDiskWriterKind[]{ TrieUtil.IMMEDIATE_FORWARD, TrieUtil.pageAwareForward(64) })
        {
            // Content is written as its index in this list.
            List<Object> written = new ArrayList<>();
            try (DataOutputBuffer out = kind.newOutput())
            {
                long root = OnDiskDeletionAwareTrieWriter.<Object, TrieTombstoneMarker>write(PartitionUpdateTrieView.of(update),
                                                                                             (o, content) -> writeIndexed(o, content, written),
                                                                                             (o, marker) -> writeIndexed(o, marker, written),
                                                                                             out,
                                                                                             kind.nodeWriterType,
                                                                                             TrieBackedRow::shouldPreserveContentWithoutChildren,
                                                                                             (TrieTombstoneMarker marker) -> TrieBackedRow.shouldPreserveContentWithoutChildren(marker));
                OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> read =
                    OnDiskDeletionAwareTrie.open(out.asNewBuffer(),
                                                 (in, length) -> written.get(in.readInt()),
                                                 (in, length) -> (TrieTombstoneMarker) written.get(in.readInt()),
                                                 TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                 kind.childOrder(),
                                                 root);
                List<Step> actual = BasicCursorWalks.walk(read.basicCursor());
                assertEquals(String.format("%s: mismatch for %s:\nexpected\n%s\nactual\n%s", kind, update, toString(expected), toString(actual)),
                             expected, actual);
                // What is serialized is what is read: nothing is written to be left unreferenced.
                long contentRead = actual.stream().mapToInt(s -> (s.content != null ? 1 : 0) + (s.deletion != null ? 1 : 0)).sum();
                assertEquals(kind + ": content serialized for " + update, contentRead, written.size());
            }
            catch (IOException e)
            {
                throw new AssertionError(e);
            }
        }
    }

    private void compareWritten(PartitionUpdate update, TrieUtil.OnDiskWriterKind kind)
    {
        // Content is written as its index in this list.
        List<Object> written = new ArrayList<>();
        try (DataOutputBuffer out = kind.newOutput())
        {
            long root = OnDiskDeletionAwareTrieWriter.<Object, TrieTombstoneMarker>write(PartitionUpdateTrieView.of(update),
                                                                                         (o, content) -> writeIndexed(o, content, written),
                                                                                         (o, marker) -> writeIndexed(o, marker, written),
                                                                                         out,
                                                                                         kind.nodeWriterType);
            OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> read =
                OnDiskDeletionAwareTrie.open(out.asNewBuffer(),
                                             (in, length) -> written.get(in.readInt()),
                                             (in, length) -> (TrieTombstoneMarker) written.get(in.readInt()),
                                             TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                             kind.childOrder(),
                                             root);
            // The markers that the view has and the conversion does not (see compare) are written with the rest.
            assertEquals(kind + ": " + update,
                         BasicCursorWalks.walk(TriePartitionUpdate.asMergableTrie(update).basicCursor()),
                         filterOutUnproductive(BasicCursorWalks.walk(read.basicCursor())));
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    private static void writeIndexed(DataOutputPlus out, Object content, List<Object> written) throws IOException
    {
        out.writeInt(written.size());
        written.add(content);
    }

    List<Step> filterOutUnproductive(List<Step> data)
    {
        return filterOutUnproductive(data, true);
    }

    List<Step> filterOutUnproductive(List<Step> data, boolean keepBranches)
    {
        return data.stream().map(s -> BasicCursorWalks.filterUnproductive(s, data, keepBranches)).filter(Predicates.notNull()).collect(Collectors.toList());
    }

    private static TrieTombstoneMarker.Kind kind(TrieTombstoneMarker.Covering covering)
    {
        return covering != null ? covering.deletionKind() : null;
    }

    private static String toString(List<Step> steps)
    {
        return steps.stream().map(Step::toString).collect(Collectors.joining("\n"));
    }
}
