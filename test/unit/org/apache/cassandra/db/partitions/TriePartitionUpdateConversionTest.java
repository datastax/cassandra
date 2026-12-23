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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Map;
import java.util.Random;
import java.util.function.IntFunction;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.context.CounterContext;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.btree.BTree;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

/// Compares the conversion of stage 2 partition updates into tries with the conversion through a trie per row, and
/// with the cursor that walks them without building a trie.
public class TriePartitionUpdateConversionTest extends CQLTester
{
    private static final int NOW = 1_700_000_000;
    private static final String COLUMNS = "v int, w text, m map<text, text>, s set<int>, l list<int>, st set<text> static, sv int static";

    @Test
    public void testRandomUpdates()
    {
        createTable("CREATE TABLE %s (k int, c text, " + COLUMNS + ", PRIMARY KEY (k, c))");
        // Short keys, keys over 128 bytes, and keys under 128 bytes whose encoding is over 128 bytes.
        String zeros = "\0x".repeat(50);
        testRandomUpdates(i -> Int32Type.instance.decompose(i),
                          i -> Clustering.make(UTF8Type.instance.decompose(i % 3 == 0 ? "c" + i
                                                                           : i % 3 == 1 ? longText(i)
                                                                           : zeros + i)));
    }

    @Test
    public void testRandomUpdatesLongPartitionKeys()
    {
        createTable("CREATE TABLE %s (k text, c text, " + COLUMNS + ", PRIMARY KEY (k, c))");
        testRandomUpdates(i -> UTF8Type.instance.decompose(longText(i) + longText(i)),
                          i -> Clustering.make(UTF8Type.instance.decompose(i % 2 == 0 ? "c" + i : longText(i))));
    }

    @Test
    public void testRandomUpdatesManyEmptyComponents()
    {
        int components = 70;
        StringBuilder columns = new StringBuilder();
        StringBuilder key = new StringBuilder();
        for (int i = 0; i < components; ++i)
        {
            columns.append("c").append(i).append(" text, ");
            key.append(", c").append(i);
        }
        createTable("CREATE TABLE %s (k int, " + columns + COLUMNS + ", PRIMARY KEY (k" + key + "))");
        testRandomUpdates(i -> Int32Type.instance.decompose(i), i -> {
            ByteBuffer[] values = new ByteBuffer[components];
            Arrays.fill(values, ByteBufferUtil.EMPTY_BYTE_BUFFER);
            values[components - 1] = UTF8Type.instance.decompose("c" + i);
            return Clustering.make(values);
        });
    }

    @Test
    public void testRandomCounterUpdates()
    {
        createTable("CREATE TABLE %s (k int, c int, a counter, b counter, sc counter static, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        Random rand = new Random(43);
        for (int iter = 0; iter < 500; ++iter)
        {
            DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(rand.nextInt(10)));
            PartitionUpdate.Builder builder = TriePartitionUpdateStage2.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 4);
            if (rand.nextInt(3) == 0)
            {
                Row.Builder row = TriePartitionUpdateStage2.FACTORY.rowBuilder(metadata.staticColumns(), false);
                row.newRow(Clustering.STATIC_CLUSTERING);
                row.addCell(counterCell(rand, column(metadata, "sc")));
                builder.add(row.build());
            }
            for (int r = rand.nextInt(4); r > 0; --r)
            {
                Row.Builder row = TriePartitionUpdateStage2.FACTORY.rowBuilder(metadata.regularColumns(), false);
                row.newRow(Clustering.make(Int32Type.instance.decompose(rand.nextInt(10))));
                if (rand.nextInt(5) == 0)
                    row.addRowDeletion(Row.Deletion.regular(DeletionTime.build(timestamp(rand), NOW)));
                if (rand.nextInt(2) == 0)
                    row.addCell(counterCell(rand, column(metadata, "a")));
                if (rand.nextInt(2) == 0)
                    row.addCell(counterCell(rand, column(metadata, "b")));
                builder.add(row.build());
            }
            PartitionUpdate update = builder.build();
            assertCursorMatchesConversion("Iteration " + iter + ", update " + update, update);
        }
    }

    @Test
    public void testCursorFallbacks()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, d int, s int static, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(0));
        Row row = BTreeRow.singleCellRow(Clustering.make(Int32Type.instance.decompose(1)),
                                         BufferCell.live(column(metadata, "v"), 100, Int32Type.instance.decompose(1)));

        PartitionUpdate.Builder builder = TriePartitionUpdateStage2.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 1);
        builder.add(row);
        assertNotNull(TriePartitionUpdate.UpdateCursor.mergable(builder.build()));

        builder = TriePartitionUpdateStage2.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 1);
        builder.addPartitionDeletion(DeletionTime.build(90, NOW));
        builder.add(row);
        assertNull(TriePartitionUpdate.UpdateCursor.mergable(builder.build()));

        builder = TriePartitionUpdateStage2.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 1);
        builder.add(new RangeTombstone(Slice.make(Clustering.make(Int32Type.instance.decompose(2)), Clustering.make(Int32Type.instance.decompose(3))),
                                       DeletionTime.build(90, NOW)));
        builder.add(row);
        assertNull(TriePartitionUpdate.UpdateCursor.mergable(builder.build()));

        // The update builders convert regular rows to BTreeRow, but keep a static row as it is.
        Row staticRow = BTreeRow.singleCellRow(Clustering.STATIC_CLUSTERING,
                                               BufferCell.live(column(metadata, "s"), 100, Int32Type.instance.decompose(1)));
        builder = BTreePartitionUpdate.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 1);
        builder.add(TrieBackedRow.from(metadata, staticRow));
        builder.add(row);
        assertNull(TriePartitionUpdate.UpdateCursor.mergable(builder.build()));

        TriePartitionUpdate trieUpdate = TriePartitionUpdate.singleRowUpdate(metadata, key, row);
        assertEquals(Long.MIN_VALUE, TriePartitionUpdate.asMergable(trieUpdate).minTimestamp);

        execute("ALTER TABLE %s DROP d");
        metadata = currentTableMetadata();
        builder = TriePartitionUpdateStage2.FACTORY.builder(metadata, key, metadata.regularAndStaticColumns(), 1);
        builder.add(row);
        assertNull(TriePartitionUpdate.UpdateCursor.mergable(builder.build()));
    }

    @Test
    public void testOtherKeyTypesConverted() throws Throwable
    {
        // Two tuples the comparator tells apart, with the same byte-comparable form.
        ByteBuffer withNull = TupleType.buildValue(new ByteBuffer[]{ null, Int32Type.instance.decompose(1) });
        ByteBuffer withEmpty = TupleType.buildValue(new ByteBuffer[]{ ByteBufferUtil.EMPTY_BYTE_BUFFER, Int32Type.instance.decompose(1) });

        createTable("CREATE TABLE %s (k int PRIMARY KEY, s set<frozen<tuple<int, int>>>) WITH memtable = 'trie'");
        execute("INSERT INTO %s (k, s) VALUES (0, ?)", CollectionSerializer.pack(Arrays.asList(withNull, withEmpty), 2));
        assertRowCount(execute("SELECT * FROM %s"), 1);
        TableMetadata metadata = currentTableMetadata();
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(0));
        Row.Builder row = TriePartitionUpdateStage2.FACTORY.rowBuilder(metadata.regularColumns(), false);
        row.newRow(Clustering.EMPTY);
        row.addCell(BufferCell.live(column(metadata, "s"), 100, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(withNull)));
        assertNull(TriePartitionUpdate.UpdateCursor.mergable(TriePartitionUpdateStage2.FACTORY.singleRowUpdate(metadata, key, row.build())));

        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)");
        metadata = currentTableMetadata();
        Row descendingRow = BTreeRow.singleCellRow(Clustering.make(Int32Type.instance.decompose(1)), BufferCell.live(column(metadata, "v"), 100, Int32Type.instance.decompose(1)));
        assertNotNull(TriePartitionUpdate.UpdateCursor.mergable(TriePartitionUpdateStage2.FACTORY.singleRowUpdate(metadata, key, descendingRow)));

        createTable("CREATE TABLE %s (k int, c frozen<tuple<int, int>>, v int, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)");
        metadata = currentTableMetadata();
        Row clusteringRow = BTreeRow.singleCellRow(Clustering.make(withEmpty), BufferCell.live(column(metadata, "v"), 100, Int32Type.instance.decompose(1)));
        assertNull(TriePartitionUpdate.UpdateCursor.mergable(TriePartitionUpdateStage2.FACTORY.singleRowUpdate(metadata, key, clusteringRow)));

        // In a cell path, the reversed empty value sorts after 1 but its byte-comparable form sorts before.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, s set<'org.apache.cassandra.db.marshal.ReversedType(org.apache.cassandra.db.marshal.Int32Type)'>) " +
                    "WITH memtable = 'trie'");
        execute("INSERT INTO %s (k, s) VALUES (0, ?)", CollectionSerializer.pack(Arrays.asList(Int32Type.instance.decompose(1), ByteBufferUtil.EMPTY_BYTE_BUFFER), 2));
        assertRowCount(execute("SELECT * FROM %s"), 1);

        // A cell path type outside ORDER_PRESERVING_KEY_TYPES.
        ByteBuffer one = DoubleType.instance.decompose(1.0);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<double, int>) WITH memtable = 'trie'");
        metadata = currentTableMetadata();
        row = TriePartitionUpdateStage2.FACTORY.rowBuilder(metadata.regularColumns(), false);
        row.newRow(Clustering.EMPTY);
        row.addCell(BufferCell.live(column(metadata, "m"), 100, Int32Type.instance.decompose(1), CellPath.create(one)));
        assertNull(TriePartitionUpdate.UpdateCursor.mergable(TriePartitionUpdateStage2.FACTORY.singleRowUpdate(metadata, key, row.build())));

        // The check follows a schema change that adds a column with another cell path type.
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = 'trie'");
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        execute("ALTER TABLE %s ADD m map<double, int>");
        metadata = currentTableMetadata();
        row = TriePartitionUpdateStage2.FACTORY.rowBuilder(metadata.regularColumns(), false);
        row.newRow(Clustering.EMPTY);
        row.addCell(BufferCell.live(column(metadata, "m"), 100, Int32Type.instance.decompose(1), CellPath.create(one)));
        assertNull(TriePartitionUpdate.UpdateCursor.mergable(TriePartitionUpdateStage2.FACTORY.singleRowUpdate(metadata, key, row.build())));
    }

    @Test
    public void testLivenessDeletedByRowDeletion()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(0));
        Row row = BTreeRow.create(Clustering.make(Int32Type.instance.decompose(1)),
                                  LivenessInfo.create(100, NOW),
                                  Row.Deletion.regular(DeletionTime.build(200, NOW)),
                                  BTree.empty());

        TriePartitionUpdate viaRowTrie = TriePartitionUpdate.singleRowUpdate(metadata, key, TrieBackedRow.from(metadata, row));
        TriePartitionUpdate direct = TriePartitionUpdate.singleRowUpdate(metadata, key, row);
        assertEquals(dump(viaRowTrie), dump(direct));
        assertEquals(0, direct.rowCountIncludingStatic);
        assertEquals(viaRowTrie.rowCountIncludingStatic, direct.rowCountIncludingStatic);
    }

    @Test
    public void testEmptyFixedWidthMapKey()
    {
        createTable("CREATE TABLE %s (k int, c int, m map<int, text>, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(0));
        Row.Builder builder = TriePartitionUpdateStage2.FACTORY.rowBuilder(metadata.regularColumns(), false);
        builder.newRow(Clustering.make(Int32Type.instance.decompose(1)));
        builder.addCell(BufferCell.live(column(metadata, "m"), 100, UTF8Type.instance.decompose("v"), CellPath.create(ByteBufferUtil.EMPTY_BYTE_BUFFER)));
        Row row = builder.build();

        TriePartitionUpdate viaRowTrie = TriePartitionUpdate.singleRowUpdate(metadata, key, TrieBackedRow.from(metadata, row));
        TriePartitionUpdate direct = TriePartitionUpdate.singleRowUpdate(metadata, key, row);
        assertEquals(dump(viaRowTrie), dump(direct));
        assertEquals(1, direct.rowCountIncludingStatic);
    }

    @Test
    public void testKeysAroundRecursivePutLength()
    {
        createTable("CREATE TABLE %s (k int, c text, v int, m map<text, text>, PRIMARY KEY (k, c))");
        TableMetadata metadata = currentTableMetadata();
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(0));
        // Row and cell paths whose encodings end below, at and above the longest key put recursively, including
        // escaped zeros, whose encoding is longer than the value.
        for (int clusteringLength = 100; clusteringLength <= 130; ++clusteringLength)
        {
            for (int pathLength = 0; pathLength <= 30; ++pathLength)
            {
                Row.Builder builder = TriePartitionUpdateStage2.FACTORY.rowBuilder(metadata.regularColumns(), false);
                builder.newRow(Clustering.make(UTF8Type.instance.decompose("c".repeat(clusteringLength))));
                builder.addCell(BufferCell.live(column(metadata, "v"), 100, Int32Type.instance.decompose(1)));
                for (String path : Arrays.asList("p".repeat(pathLength), "q" + "\0".repeat(pathLength)))
                    builder.addCell(BufferCell.live(column(metadata, "m"), 100, UTF8Type.instance.decompose("v"), CellPath.create(UTF8Type.instance.decompose(path))));
                Row row = builder.build();

                TriePartitionUpdate viaRowTrie = TriePartitionUpdate.singleRowUpdate(metadata, key, TrieBackedRow.from(metadata, row));
                TriePartitionUpdate direct = TriePartitionUpdate.singleRowUpdate(metadata, key, row);
                assertEquals(dump(viaRowTrie), dump(direct));
            }
        }
    }

    private void testRandomUpdates(IntFunction<ByteBuffer> keys, IntFunction<Clustering<?>> clusterings)
    {
        TableMetadata metadata = currentTableMetadata();
        Random rand = new Random(42);
        for (int iter = 0; iter < 2000; ++iter)
        {
            DecoratedKey key = metadata.partitioner.decorateKey(keys.apply(rand.nextInt(10)));
            PartitionUpdate.Factory factory = rand.nextInt(4) == 0 ? BTreePartitionUpdate.FACTORY : TriePartitionUpdateStage2.FACTORY;
            PartitionUpdate.Builder builder = factory.builder(metadata, key, metadata.regularAndStaticColumns(), 4);
            if (rand.nextInt(6) == 0)
                builder.addPartitionDeletion(DeletionTime.build(timestamp(rand), NOW));
            if (rand.nextInt(3) == 0)
                builder.add(randomRow(metadata, rand, Clustering.STATIC_CLUSTERING));
            int rows = rand.nextInt(4);
            for (int r = 0; r < rows; ++r)
                builder.add(randomRow(metadata, rand, clusterings.apply(rand.nextInt(20))));
            if (rand.nextInt(5) == 0)
            {
                Clustering<?> start = clusterings.apply(rand.nextInt(20));
                Clustering<?> end = clusterings.apply(rand.nextInt(20));
                Slice slice = metadata.comparator.compare(start, end) <= 0 ? Slice.make(start, end) : Slice.make(end, start);
                builder.add(new RangeTombstone(slice, DeletionTime.build(timestamp(rand), NOW)));
            }
            PartitionUpdate update = builder.build();

            TriePartitionUpdate viaRowTries;
            try (UnfilteredRowIterator iterator = update.unfilteredIterator())
            {
                viaRowTries = TriePartitionUpdate.fromIterator(Transformation.apply(iterator, new Transformation<>()
                {
                    @Override
                    protected Row applyToRow(Row row)
                    {
                        return TrieBackedRow.from(metadata, row);
                    }

                    @Override
                    protected Row applyToStatic(Row row)
                    {
                        return row.isEmpty() ? row : TrieBackedRow.from(metadata, row);
                    }
                }));
            }
            TriePartitionUpdate direct = TriePartitionUpdate.asTrieUpdate(update);
            String message = "Iteration " + iter + ", update " + update;
            assertEquals(message, dump(viaRowTries), dump(direct));
            if (update.partitionLevelDeletion().isLive() && !update.deletionInfo().hasRanges())
                assertCursorMatchesConversion(message, update);
            else
                assertNull(message, TriePartitionUpdate.UpdateCursor.mergable(update));
            assertEquals(message, viaRowTries.rowCountIncludingStatic, direct.rowCountIncludingStatic);
            assertEquals(message, viaRowTries.tombstoneCount, direct.tombstoneCount);

            if (update.rowCount() == 1 && update.staticRow().isEmpty() && update.deletionInfo().isLive())
            {
                Row row = update.rowIterator().next();
                TriePartitionUpdate rowViaRowTrie = TriePartitionUpdate.singleRowUpdate(metadata, key, TrieBackedRow.from(metadata, row));
                TriePartitionUpdate rowDirect = TriePartitionUpdate.singleRowUpdate(metadata, key, row);
                assertEquals(message, dump(rowViaRowTrie), dump(rowDirect));
                assertEquals(message, rowViaRowTrie.rowCountIncludingStatic, rowDirect.rowCountIncludingStatic);
            }
        }
    }

    /// The cursor must give the same content objects, deletions and timestamp bound as the conversion.
    private static void assertCursorMatchesConversion(String message, PartitionUpdate update)
    {
        TriePartitionUpdate.Mergable walked = TriePartitionUpdate.UpdateCursor.mergable(update);
        assertNotNull(message, walked);
        TriePartitionUpdate.Mergable converted = TriePartitionUpdate.convertToMergable(update);
        assertEquals(message, dumpWithIdentity(converted.trie), dumpWithIdentity(walked.trie));
        assertEquals(message, converted.minTimestamp, walked.minTimestamp);
        // Lookups descend with skipTo.
        for (Map.Entry<ByteComparable.Preencoded, Object> entry : converted.trie.contentOnlyTrie().entrySet())
            assertSame(message, entry.getValue(), walked.trie.get(entry.getKey()));
    }

    private static String dumpWithIdentity(DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        return trie.dump(o -> o.getClass().getSimpleName() + '@' + System.identityHashCode(o) + ' ' + o);
    }

    private static String dump(TriePartitionUpdate update)
    {
        // Drop the identity of the trie's marker objects.
        return update.trie().dump(Object::toString).replaceAll(" -> \\[[A-Z]+@[0-9a-f]+\\]", "");
    }

    private static long timestamp(Random rand)
    {
        return 100 + rand.nextInt(20);
    }

    private static Row randomRow(TableMetadata metadata, Random rand, Clustering<?> clustering)
    {
        boolean isStatic = clustering == Clustering.STATIC_CLUSTERING;
        Row.Builder builder = TriePartitionUpdateStage2.FACTORY.rowBuilder(isStatic ? metadata.staticColumns() : metadata.regularColumns(), false);
        builder.newRow(clustering);
        if (!isStatic && rand.nextInt(2) == 0)
            builder.addPrimaryKeyLivenessInfo(rand.nextInt(4) == 0 ? LivenessInfo.expiring(timestamp(rand), 1000, NOW)
                                                                   : LivenessInfo.create(timestamp(rand), NOW));
        // Some row deletions delete everything in the row but the cells with long paths.
        if (!isStatic && rand.nextInt(5) == 0)
            builder.addRowDeletion(Row.Deletion.regular(DeletionTime.build(rand.nextInt(3) == 0 ? 150 : timestamp(rand), NOW)));
        if (isStatic)
        {
            if (rand.nextInt(2) == 0)
                builder.addCell(cell(rand, column(metadata, "sv"), Int32Type.instance.decompose(rand.nextInt()), null));
            addComplexColumn(metadata, rand, builder, "st");
        }
        else
        {
            if (rand.nextInt(2) == 0)
                builder.addCell(cell(rand, column(metadata, "v"), Int32Type.instance.decompose(rand.nextInt()), null));
            if (rand.nextInt(2) == 0)
                builder.addCell(cell(rand, column(metadata, "w"), UTF8Type.instance.decompose(value(rand)), null));
            addComplexColumn(metadata, rand, builder, "m");
            addComplexColumn(metadata, rand, builder, "s");
            addComplexColumn(metadata, rand, builder, "l");
        }
        Row row = builder.build();
        // Rows made without a builder can keep liveness that their own deletion deletes.
        if (!isStatic && rand.nextInt(4) == 0)
            return BTreeRow.create(clustering,
                                   LivenessInfo.create(timestamp(rand), NOW),
                                   Row.Deletion.regular(DeletionTime.build(timestamp(rand), NOW)),
                                   ((BTreeRow) row).getBTree());
        return row;
    }

    private static void addComplexColumn(TableMetadata metadata, Random rand, Row.Builder builder, String name)
    {
        ColumnMetadata column = column(metadata, name);
        if (rand.nextInt(3) == 0)
            builder.addComplexDeletion(column, DeletionTime.build(timestamp(rand), NOW));
        int cells = rand.nextInt(4);
        for (int i = 0; i < cells; ++i)
        {
            if (name.equals("s"))
            {
                builder.addCell(cell(rand, column, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(Int32Type.instance.decompose(rand.nextInt(10)))));
                continue;
            }
            if (name.equals("l"))
            {
                CellPath path = CellPath.create(TimeUUID.atUnixMicrosWithLsb(rand.nextInt(10), 0).toBytes());
                builder.addCell(cell(rand, column, Int32Type.instance.decompose(rand.nextInt()), path));
                continue;
            }
            ByteBuffer value = UTF8Type.instance.decompose(value(rand));
            if (rand.nextInt(4) == 0)
            {
                // Long paths with newer timestamps than any deletion, which the row deletions never shadow.
                CellPath path = CellPath.create(UTF8Type.instance.decompose(longText(rand.nextInt(10))));
                builder.addCell(BufferCell.live(column, 200 + rand.nextInt(20), value, path));
            }
            else
            {
                builder.addCell(cell(rand, column, value, CellPath.create(UTF8Type.instance.decompose("k" + rand.nextInt(10)))));
            }
        }
    }

    private static BufferCell cell(Random rand, ColumnMetadata column, ByteBuffer value, CellPath path)
    {
        switch (rand.nextInt(6))
        {
            case 0: return BufferCell.expiring(column, timestamp(rand), 1000, NOW, value, path);
            case 1: return BufferCell.tombstone(column, timestamp(rand), NOW, path);
            default: return BufferCell.live(column, timestamp(rand), value, path);
        }
    }

    private static BufferCell counterCell(Random rand, ColumnMetadata column)
    {
        return BufferCell.live(column, timestamp(rand), CounterContext.instance().createLocal(rand.nextInt(100)));
    }

    private static String value(Random rand)
    {
        return rand.nextInt(3) == 0 ? "a value too long for a trie cell " + rand.nextInt() : "x" + rand.nextInt(100);
    }

    private static String longText(int i)
    {
        StringBuilder text = new StringBuilder();
        while (text.length() < 200)
            text.append("long-key-").append(i);
        return text.toString();
    }

    private static ColumnMetadata column(TableMetadata metadata, String name)
    {
        return metadata.getColumn(ByteBufferUtil.bytes(name));
    }
}
