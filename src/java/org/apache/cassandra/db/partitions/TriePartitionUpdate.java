/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterators;
import com.google.common.collect.MapMaker;
import com.google.common.primitives.Ints;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import net.openhft.chronicle.values.NotNull;
import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionInfo;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.MutableDeletionInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LexicalUUIDType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MultiCellCapableType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.SortedEntriesCursor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/**
 * A trie-backed PartitionUpdate. Immutable.
 * <p>
 * Provides factories for simple variations (e.g. singleRowUpdate) and a mutable builder for constructing one.
 * The builder holds a mutable trie to which content may be added in any order, also taking care of
 * merging any duplicate rows, and keeping track of statistics and column coverage.
 */
public class TriePartitionUpdate extends TrieBackedPartition implements PartitionUpdate
{
    protected static final Logger logger = LoggerFactory.getLogger(TriePartitionUpdate.class);

    public static final Factory FACTORY = new TrieFactory();

    private static EnumSet<TrieTombstoneMarker.Kind> ROW_DELETION_KINDS =
        EnumSet.of(TrieTombstoneMarker.Kind.ROW, TrieTombstoneMarker.Kind.RANGE, TrieTombstoneMarker.Kind.PARTITION);

    final int dataSize;

    private TriePartitionUpdate(TableMetadata metadata,
                                DecoratedKey key,
                                RegularAndStaticColumns columns,
                                EncodingStats stats,
                                int rowCountIncludingStatic,
                                int tombstoneCount,
                                int dataSize,
                                InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        super(key, columns, stats, rowCountIncludingStatic, tombstoneCount, trie, metadata);
        this.dataSize = dataSize;
    }

    /// This is extremely inefficient and is to be used by tests only.
    @Override
    public boolean equals(Object obj)
    {
        if (obj == this)
            return true;
        if (!(obj instanceof TriePartitionUpdate))
            return false;

        TriePartitionUpdate that = (TriePartitionUpdate) obj;
        return partitionKey.equals(that.partitionKey)
               && metadata().id.equals(that.metadata().id)
               && deletionInfo().equals(that.deletionInfo())
               && staticRow().equals(that.staticRow())
               && Iterators.elementsEqual(rowIterator(), that.rowIterator());
    }

    @Override
    public int hashCode()
    {
        throw new UnsupportedOperationException();
    }

    /** @see PartitionUpdate.Factory#emptyUpdate  */
    public static TriePartitionUpdate emptyUpdate(TableMetadata metadata, DecoratedKey key)
    {
        return new TriePartitionUpdate(metadata,
                                       key,
                                       RegularAndStaticColumns.NONE,
                                       EncodingStats.NO_STATS,
                                       0,
                                       0,
                                       0,
                                       newTrieWithPartitionMarker());
    }

    /** @see PartitionUpdate.Factory#fullPartitionDelete */
    public static TriePartitionUpdate fullPartitionDelete(TableMetadata metadata, DecoratedKey key, long timestamp, long nowInSec)
    {
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = newTrieWithPartitionMarker();
        DeletionTime deletionTime = DeletionTime.build(timestamp, nowInSec);
        putPartitionDeletionInTrie(makeNoConflictMutator(trie), deletionTime);
        return new TriePartitionUpdate(metadata,
                                       key,
                                       RegularAndStaticColumns.NONE,
                                       new EncodingStats(timestamp, nowInSec, LivenessInfo.NO_TTL),
                                       0,
                                       1,
                                       deletionTime.dataSize(),
                                       trie);
    }

    /** @see PartitionUpdate.Factory#singleRowUpdate */
    public static TriePartitionUpdate singleRowUpdate(TableMetadata metadata, DecoratedKey key, Row row)
    {
        EncodingStats stats = row.isEmpty() ? EncodingStats.NO_STATS : EncodingStats.Collector.forRow(row);
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = newTrieWithPartitionMarker();

        RegularAndStaticColumns columns;
        if (row.isStatic())
            columns = new RegularAndStaticColumns(Columns.from(row.columns()), Columns.NONE);
        else
            columns = new RegularAndStaticColumns(Columns.NONE, Columns.from(row.columns()));

        // Only count the row if it has live data, as the other ways of building trie-backed partitions do.
        boolean hasLiveData = putInTrie(trie, makeNoConflictMutator(trie), metadata, metadata.comparator, row);

        return new TriePartitionUpdate(metadata, key, columns, stats, hasLiveData ? 1 : 0, row.deletion().isLive() ? 0 : 1, row.dataSize(), trie);
    }

    /** @see PartitionUpdate.Factory#fromIterator(UnfilteredRowIterator)  */
    @SuppressWarnings("resource")
    public static TriePartitionUpdate fromIterator(UnfilteredRowIterator iterator)
    {
        ContentBuilder builder = build(iterator, true);

        return new TriePartitionUpdate(iterator.metadata(),
                                       iterator.partitionKey(),
                                       iterator.columns(),
                                       iterator.stats(),
                                       builder.rowCountIncludingStatic(),
                                       builder.tombstoneCount(),
                                       builder.dataSize(),
                                       builder.trie());
    }

    /**
     * Convert the given update (with unknown implementation type) to a TriePartitionUpdate for insertion in a trie.
     */
    public static TriePartitionUpdate asTrieUpdate(PartitionUpdate update)
    {
        if (update instanceof TriePartitionUpdate)
            return (TriePartitionUpdate) update;

        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            return fromIterator(iterator);
        }
    }

    /// Returns the trie representation of the given update (with unknown implementation type), including the partition
    /// key prefix, and a lower bound of the timestamps of its data and deletions. Most stage 2 updates are walked by an
    /// [UpdateCursor] instead of being converted. The bound is `Long.MIN_VALUE` for an update that is already a
    /// [TriePartitionUpdate].
    public static Mergable asMergable(PartitionUpdate update)
    {
        if (update instanceof TriePartitionUpdate)
            return new Mergable(((TriePartitionUpdate) update).trie.prefixedBy(update.partitionKey()), Long.MIN_VALUE);

        Mergable mergable = UpdateCursor.mergable(update);
        return mergable != null ? mergable : convertToMergable(update);
    }

    @VisibleForTesting
    static Mergable convertToMergable(PartitionUpdate update)
    {
        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            MinTimestampBuilder builder = build(iterator, new MinTimestampBuilder(iterator));
            return new Mergable(builder.trie().prefixedBy(update.partitionKey()), builder.minTimestamp);
        }
    }

    /// Walks a stage 2 update as the trie that [#convertToMergable] would build, so that it can be merged into a trie
    /// without building that trie. Rows are walked as they are, so their cells must be of the update's columns. Updates
    /// with a partition deletion or range tombstones, updates of tables with dropped columns or with other clustering
    /// types (or their reversed forms) or cell path types than [#ORDER_PRESERVING_KEY_TYPES], and trie-backed rows are
    /// converted instead.
    @VisibleForTesting
    static class UpdateCursor extends SortedEntriesCursor<Object, TrieTombstoneMarker>
    {
        private enum State { PARTITION, ROW, COLUMN, CELL, DONE }

        private final PartitionUpdate update;
        private final TableMetadata metadata;
        private final DeletionAwareTrie<Object, TrieTombstoneMarker> deletions;
        private final Iterator<Row> rows;
        private State state = State.PARTITION;
        private int partitionKeyLength;

        private Row row;
        private Object2IntHashMap<ColumnIdentifier> columnIds;
        private DeletionTime rowDeletion;
        private int rowPathLength;
        private Iterator<ColumnData> columns;

        private ComplexColumnData complexColumn;
        private int columnPathLength;
        private Iterator<Cell<?>> cells;

        /// Returns the update as a [Mergable] walked by this cursor, or null if it must be converted.
        static Mergable mergable(PartitionUpdate update)
        {
            // The conversion reads the update through its iterator, which also leaves out data of dropped columns.
            if (!update.partitionLevelDeletion().isLive() || update.deletionInfo().hasRanges() || !update.metadata().droppedColumns.isEmpty())
                return null;
            if (!hasDistinctKeys(update.metadata()))
                return null;

            // Collected once, as a stage 2 update rebuilds its rows on every iteration.
            List<Row> rows = new ArrayList<>();
            Row staticRow = update.staticRow();
            if (!staticRow.isEmpty())
                rows.add(staticRow);
            for (Row row : update.rows())
                rows.add(row);

            long minTimestamp = Long.MAX_VALUE;
            boolean hasDeletions = false;
            for (Row row : rows)
            {
                if (row instanceof TrieBackedRow)
                    return null;
                minTimestamp = MinTimestampBuilder.minTimestamp(row, minTimestamp);
                hasDeletions |= hasDeletions(row);
            }

            DeletionAwareTrie<Object, TrieTombstoneMarker> deletions = hasDeletions ? deletionsTrie(update.metadata(), rows) : null;
            return new Mergable(direction -> {
                assert direction == Direction.FORWARD;
                return new UpdateCursor(update, rows, deletions);
            }, minTimestamp);
        }

        /// Types whose comparator agrees with their byte-comparable form, in order and equality. The cursor needs
        /// strictly increasing keys, which other types don't always give; the conversion merges or orders them.
        private static final Set<AbstractType<?>> ORDER_PRESERVING_KEY_TYPES =
            ImmutableSet.of(AsciiType.instance, UTF8Type.instance, BytesType.instance, BooleanType.instance,
                            ByteType.instance, ShortType.instance, Int32Type.instance, LongType.instance,
                            TimestampType.instance, SimpleDateType.instance, TimeType.instance, UUIDType.instance,
                            TimeUUIDType.instance, LexicalUUIDType.instance, InetAddressType.instance);

        /// Whether each version of a table's metadata has only [#ORDER_PRESERVING_KEY_TYPES] as clustering and cell path
        /// types.
        private static final Map<TableMetadata, Boolean> distinctKeys = new MapMaker().weakKeys().makeMap();

        private static boolean hasDistinctKeys(TableMetadata metadata)
        {
            return distinctKeys.computeIfAbsent(metadata, UpdateCursor::computeDistinctKeys);
        }

        private static boolean computeDistinctKeys(TableMetadata metadata)
        {
            // Clusterings encode a reversed empty value after the others, as the comparator orders it; cell paths don't.
            for (AbstractType<?> type : metadata.comparator.subtypes())
            {
                if (!ORDER_PRESERVING_KEY_TYPES.contains(type instanceof ReversedType ? ((ReversedType<?>) type).baseType : type))
                    return false;
            }
            for (ColumnMetadata column : metadata.regularAndStaticColumns())
            {
                if (column.isComplex() && !ORDER_PRESERVING_KEY_TYPES.contains(((MultiCellCapableType<?>) column.type).nameComparator()))
                    return false;
            }
            return true;
        }

        private static boolean hasDeletions(Row row)
        {
            return !row.deletion().isLive() || row.hasComplexDeletion();
        }

        private static DeletionAwareTrie<Object, TrieTombstoneMarker> deletionsTrie(TableMetadata metadata, List<Row> rows)
        {
            InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = TrieBackedRow.newTrie();
            InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator = makeNoConflictMutator(trie);
            try
            {
                for (Row row : rows)
                {
                    if (hasDeletions(row))
                        putDeletions(mutator, metadata, row);
                }
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new AssertionError(e);
            }
            return trie;
        }

        private static void putDeletions(InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator,
                                         TableMetadata metadata,
                                         Row row)
        throws TrieSpaceExhaustedException
        {
            TrieBackedRow.putDeletionsInPartitionTrie(mutator,
                                                      TrieBackedRow.columnIds(metadata, row.clustering()),
                                                      metadata.comparator.asByteComparable(row.clustering()),
                                                      row);
        }

        private UpdateCursor(PartitionUpdate update, List<Row> rows, DeletionAwareTrie<Object, TrieTombstoneMarker> deletions)
        {
            super(BYTE_COMPARABLE_VERSION);
            this.update = update;
            this.metadata = update.metadata();
            this.deletions = deletions;
            this.rows = rows.iterator();
            start();
        }

        @Override
        protected Object nextEntry()
        {
            while (true)
            {
                switch (state)
                {
                    case PARTITION:
                        partitionKeyLength = append(0, update.partitionKey().asComparableBytes(BYTE_COMPARABLE_VERSION));
                        nextKeyLength = partitionKeyLength;
                        nextDeletions = deletions;
                        state = State.ROW;
                        return PARTITION_MARKER;
                    case ROW:
                    {
                        if (!rows.hasNext())
                        {
                            state = State.DONE;
                            return null;
                        }
                        row = rows.next();
                        Clustering<?> clustering = row.clustering();
                        columnIds = TrieBackedRow.columnIds(metadata, clustering);
                        rowDeletion = row.deletion().time();
                        rowPathLength = append(partitionKeyLength, metadata.comparator.asByteComparable(clustering).asComparableBytes(BYTE_COMPARABLE_VERSION));
                        columns = row.iterator();
                        state = State.COLUMN;
                        nextKeyLength = rowPathLength;
                        // Deleted data is left out, so the row's deletions don't need to be applied to what is walked.
                        LivenessInfo info = row.primaryKeyLivenessInfo();
                        if (!info.isEmpty() && !rowDeletion.deletes(info))
                            return info;
                        if (hasLiveCells(row))
                            return LivenessInfo.EMPTY;
                        state = State.ROW;
                        break;
                    }
                    case COLUMN:
                    {
                        if (!columns.hasNext())
                        {
                            state = State.ROW;
                            break;
                        }
                        ColumnData cd = columns.next();
                        ColumnMetadata column = cd.column();
                        assert column.isStatic() == (row.clustering() == Clustering.STATIC_CLUSTERING) : "Column is " + column + ", clustering = " + row.clustering();
                        columnPathLength = append(rowPathLength, TrieBackedRow.columnPath(columnIds, column));
                        if (column.isSimple())
                        {
                            if (rowDeletion.deletes((Cell<?>) cd))
                                break;
                            nextKeyLength = columnPathLength;
                            return cd;
                        }
                        complexColumn = (ComplexColumnData) cd;
                        if (!hasLiveCells(complexColumn))
                            break;
                        cells = complexColumn.iterator();
                        state = State.CELL;
                        nextKeyLength = columnPathLength;
                        return TrieBackedRow.COMPLEX_COLUMN_MARKER;
                    }
                    case CELL:
                    {
                        if (!cells.hasNext())
                        {
                            state = State.COLUMN;
                            break;
                        }
                        Cell<?> cell = cells.next();
                        if (rowDeletion.deletes(cell) || complexColumn.complexDeletion().deletes(cell))
                            break;
                        nextKeyLength = append(columnPathLength, TrieBackedRow.cellPathKey(cell.column(), cell.path(), BYTE_COMPARABLE_VERSION));
                        return cell;
                    }
                    case DONE:
                        return null;
                }
            }
        }

        private boolean hasLiveCells(Row row)
        {
            for (ColumnData cd : row)
            {
                if (cd.column().isSimple() ? !rowDeletion.deletes((Cell<?>) cd) : hasLiveCells((ComplexColumnData) cd))
                    return true;
            }
            return false;
        }

        private boolean hasLiveCells(ComplexColumnData column)
        {
            DeletionTime complexDeletion = column.complexDeletion();
            for (Cell<?> cell : column)
            {
                if (!rowDeletion.deletes(cell) && !complexDeletion.deletes(cell))
                    return true;
            }
            return false;
        }
    }

    public static class Mergable
    {
        public final DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        public final long minTimestamp;

        Mergable(DeletionAwareTrie<Object, TrieTombstoneMarker> trie, long minTimestamp)
        {
            this.trie = trie;
            this.minTimestamp = minTimestamp;
        }
    }

    /// Builds an update's trie and finds the lowest timestamp of its data and deletions.
    private static class MinTimestampBuilder extends ContentBuilder
    {
        long minTimestamp;

        MinTimestampBuilder(UnfilteredRowIterator iterator)
        {
            super(iterator.metadata(), iterator.partitionLevelDeletion(), iterator.isReverseOrder(), false);
            DeletionTime partitionDeletion = iterator.partitionLevelDeletion();
            minTimestamp = partitionDeletion.isLive() ? Long.MAX_VALUE : partitionDeletion.markedForDeleteAt();
        }

        @Override
        public ContentBuilder addRow(Row row)
        {
            minTimestamp = minTimestamp(row, minTimestamp);
            return super.addRow(row);
        }

        static long minTimestamp(Row row, long min)
        {
            if (!row.primaryKeyLivenessInfo().isEmpty())
                min = Math.min(min, row.primaryKeyLivenessInfo().timestamp());
            if (!row.deletion().isLive())
                min = Math.min(min, row.deletion().time().markedForDeleteAt());
            return row.accumulate(MinTimestampBuilder::minColumnTimestamp, min);
        }

        private static long minColumnTimestamp(ColumnData data, long min)
        {
            if (data.column().isSimple())
                return Math.min(min, ((Cell<?>) data).timestamp());

            ComplexColumnData complexData = (ComplexColumnData) data;
            if (!complexData.complexDeletion().isLive())
                min = Math.min(min, complexData.complexDeletion().markedForDeleteAt());
            return complexData.accumulate((cell, cellsMin) -> Math.min(cellsMin, cell.timestamp()), min);
        }

        @Override
        public ContentBuilder addRangeTombstoneMarker(RangeTombstoneMarker marker)
        {
            minTimestamp = Math.min(minTimestamp, marker.minTimestamp());
            return super.addRangeTombstoneMarker(marker);
        }
    }

    /**
     * Return the given update's trie representation without the partition prefix. Used for testing.
     */
    public static DeletionAwareTrie<Object, TrieTombstoneMarker> asMergableTrieWithoutPartitionPrefix(PartitionUpdate update)
    {
        return asTrieUpdate(update).trie;
    }

    @Override
    public TriePartitionUpdate withUpdatedTimestamps(long newTimestamp)
    {

        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> t = TrieBackedRow.newTrie();
        try
        {
            t.apply(trie,
                    (shouldBeNull, o) ->
                    {
                        assert shouldBeNull == null;
                        if (o instanceof Cell<?>)
                            return ((Cell<?>) o).updateAllTimestamp(newTimestamp);

                        if (o == TrieBackedRow.COMPLEX_COLUMN_MARKER)
                            return o;

                        if (o == LivenessInfo.EMPTY)
                            return o;   // Empty liveness should remain unchanged.

                        if (o instanceof LivenessInfo)
                            return ((LivenessInfo) o).withUpdatedTimestamp(newTimestamp);

                        if (o instanceof PartitionMarker)
                            return o;

                        throw new AssertionError("Unexpected data in trie: " + o);
                    },
                    (shouldBeNull, o) ->
                    {
                        assert shouldBeNull == null;
                        return o.withUpdatedTimestamp(newTimestamp - 1);
                    },
                    noIncomingSelfDeletion(),
                    noExistingSelfDeletion(),
                    true,
                    x -> false);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        // Note: the tombstoneCount here may be an overestimation (some boundaries become covering deletions).
        return new TriePartitionUpdate(metadata, partitionKey, columns, stats, rowCountIncludingStatic, tombstoneCount, dataSize, t);
    }

    @Override
    public DeletionInfo deletionInfo()
    {
        // Collect deletion info from the trie.
        DeletionTime partitionLevelDeletion = partitionLevelDeletion();
        MutableDeletionInfo.Builder builder = MutableDeletionInfo.builder(partitionLevelDeletion, metadata.comparator, false);
        for (Map.Entry<ByteComparable.Preencoded, TrieTombstoneMarker> entry : trie.deletionBranchAtRoot().entrySet())
        {
            RangeTombstoneMarker marker = entry.getValue().toRangeTombstoneMarker(entry.getKey(), BYTE_COMPARABLE_VERSION, metadata.comparator);
            if (marker != null)
                builder.add(marker);
        }
        return builder.build();
    }

    /// @inheritDoc
    /// Note: This will not count rows that contain only column-level deletions, as these are not represented in either
    /// the live row count or the tombstone count. As this method is meant to get an approximation, we would rather
    /// spare the cost of correcting this.
    @Override
    public int operationCount()
    {
        return rowCountIncludingStatic + tombstoneCount;
    }


    /// @inheritDoc
    /// Note: This will not count rows that contain only column-level deletions, as these are not represented in either
    /// the live row count or the tombstone count. As this method is meant to get an approximation, we would rather
    /// spare the cost of correcting this.
    @Override
    public int affectedRowCount()
    {
        // If there is a partition-level deletion, we intend to delete at least the columns of one row.
        if (!partitionLevelDeletion().isLive())
            return 1;

        return rowCountIncludingStatic + tombstoneCount;
    }

    @Override
    public int affectedColumnCount()
    {
        // If there is a partition-level deletion, we intend to delete at least the columns of one row.
        if (!partitionLevelDeletion().isLive())
            return metadata().regularAndStaticColumns().size();

        return TrieBackedRow.countColumns(trie) +
               // Each range delete should correspond to at least one intended row deletion, and with it, its regular columns.
               tombstoneCount * metadata().regularColumns().size();
    }

    @Override
    public int dataSize()
    {
        return dataSize;
    }

    @Override
    public long unsharedHeapSize()
    {
        assert trie instanceof InMemoryDeletionAwareTrie;
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> inMemoryTrie = (InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>) trie;
        class Collector implements DeletionAwareTrie.ValueConsumer<Object, TrieTombstoneMarker>
        {
            long heapSize = inMemoryTrie.usedSizeOnHeap();

            @Override
            public void deletionMarker(TrieTombstoneMarker marker)
            {
                heapSize += marker.unsharedHeapSize();
            }

            @Override
            public void content(Object o)
            {
                if (o instanceof Cell)
                    heapSize += ((Cell<?>) o).unsharedHeapSize();
                else if (o instanceof LivenessInfo)
                    heapSize += ((LivenessInfo) o).unsharedHeapSize();
            }
        }
        Collector collector = new Collector();
        inMemoryTrie.process(Direction.FORWARD, collector);
        return collector.heapSize;
    }

    @Override
    public void validate()
    {
        for (Iterator<Row> it = rowsIncludingStatic(); it.hasNext();)
        {
            Row row = it.next();
            metadata().comparator.validate(row.clustering());

            for (Cell<?> cell : row.cells())
                cell.validate();
        }
    }

    @Override
    public long maxTimestamp()
    {
        long maxTimestamp = LivenessInfo.NO_TIMESTAMP;
        for (Iterator<TrieTombstoneMarker> it = trie.deletionBranchAtRoot().valueIterator(); it.hasNext();)
        {
            TrieTombstoneMarker next = it.next();
            DeletionTime pointDeletion = next.pointDeletion();
            if (pointDeletion != null)
                maxTimestamp = Math.max(maxTimestamp, pointDeletion.markedForDeleteAt());
            DeletionTime rightDeletion = next.rightDeletion(); // we can ignore left side as it has appeared on the right first
            if (rightDeletion != null)
                maxTimestamp = Math.max(maxTimestamp, rightDeletion.markedForDeleteAt());
        }
        for (Iterator<Row> it = rowsIncludingStatic(); it.hasNext();)
            maxTimestamp = Math.max(maxTimestamp, Rows.collectMaxTimestamp(it.next()));

        return maxTimestamp;
    }

    @Override
    public List<CounterMark> collectCounterMarks()
    {
        assert metadata().isCounter();
        // We will take aliases on the rows of this update, and update them in-place. So we should be sure the
        // update is now immutable for all intent and purposes.
        List<CounterMark> marks = new ArrayList<>();
        for (Iterator<Row> it = rowsIncludingStatic(); it.hasNext();)
        {
            Row row = it.next();
            addMarksForRow(row, marks);
        }
        return marks;
    }

    private void addMarksForRow(Row row, List<CounterMark> marks)
    {
        for (Cell<?> cell : row.cells())
        {
            if (cell.isCounterCell())
                marks.add(new CounterMark(this, row, cell.column(), cell.path()));
        }
    }

    @Override
    public void setCounterMarkValue(CounterMark mark, ByteBuffer value)
    {
        Row row = mark.row();
        ColumnMetadata column = mark.column();
        CellPath path = mark.path();
        ByteComparable key = v ->
            ByteSource.concat(metadata.comparator.asByteComparable(row.clustering()).asComparableBytes(v),
                              TrieBackedRow.columnKey(columns.columns(row.isStatic()), column),
                              path != null ? TrieBackedRow.cellPathKey(column, path, v) : ByteSource.EMPTY);
        try
        {
            ((InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>) trie).apply(
                DeletionAwareTrie.<ByteBuffer, TrieTombstoneMarker>singleton(key, BYTE_COMPARABLE_VERSION, value),
                (c, v) -> ((Cell) c).withUpdatedValue(v),
                (x, y) -> x,
                (x, y) -> x,
                (x, y) -> y,
                true,
                Predicates.alwaysFalse()
            );
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
    }

    @Override
    public PartitionUpdate withOnlyPresentColumns()
    {
        Set<ColumnMetadata> columnSet = new HashSet<>();

        for (Row row : rows())
            for (ColumnData column : row)
                columnSet.add(column.column());

        RegularAndStaticColumns columns = RegularAndStaticColumns.builder().addAll(columnSet).build();
        return new TriePartitionUpdate(metadata,
                                       partitionKey,
                                       columns,
                                       stats,
                                       rowCountIncludingStatic,
                                       tombstoneCount,
                                       dataSize,
                                       (InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>) trie);
    }

    /// Returns true iff the given marker has a new row-level deletion on its right side.
    static boolean startsRowDeletion(TrieTombstoneMarker update)
    {
        TrieTombstoneMarker.Covering right = update.rightDeletion();
        // Don't count if it's not a boundary, or if it does not introduce a new deletion
        // (row level marker under covering deletion).
        TrieTombstoneMarker.Covering left = update.leftDeletion();
        if (right == null || Objects.equals(right, left))
            return false;

        // Note that we will overcount boundaries under a covering deletion (we count once
        // on entry, and once on exit). There's no easy way to avoid this and not risk
        // undercounting (e.g. when two ranges partially overlap).

        return ROW_DELETION_KINDS.contains(right.deletionKind()) && (left == null || ROW_DELETION_KINDS.contains(left.deletionKind()));
    }

    /**
     * Builder for PartitionUpdates
     *
     * This class is not thread safe, but the PartitionUpdate it produces is (since it is immutable).
     */
    public static class Builder implements PartitionUpdate.Builder
    {
        private final TableMetadata metadata;
        private final DecoratedKey key;
        private final RegularAndStaticColumns columns;
        private final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> trie = newTrieWithPartitionMarker();
        private final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator;
        private final EncodingStats.Collector statsCollector = new EncodingStats.Collector();
        /// Counts live rows (i.e. instances of LivenessInfo including EMPTY)
        private int rowCountIncludingStatic;
        /// Counts tombstone ranges and row deletions
        private int tombstoneCount;
        private long dataSize;

        private boolean isBuilt;

        public Builder(TableMetadata metadata,
                       DecoratedKey key,
                       RegularAndStaticColumns columns)
        {
            this.metadata = metadata;
            this.key = key;
            this.columns = columns;
            isBuilt = false;
            rowCountIncludingStatic = 0;
            tombstoneCount = 0;
            dataSize = 0;
            mutator = trie.mutator(this::mergeIncomingData,
                                   this::mergeTombstones,
                                   this::applyIncomingTombstone,
                                   this::applyExistingTombstoneToIncomingRow,
                                   true,
                                   Predicates.alwaysFalse(),
                                   Predicates.alwaysFalse(),
                                   this::dropLevelMarker);
        }

        void assertNotBuilt()
        {
            assert !isBuilt : "A PartitionUpdate.Builder cannot be used after build()";
        }

        @Override
        public void add(Row row)
        {
            assertNotBuilt();
            if (row.isEmpty())
                return;

            putInTrie(mutator, metadata, metadata.comparator, row);
        }

        @Override
        public void addPartitionDeletion(DeletionTime deletionTime)
        {
            assertNotBuilt();
            putPartitionDeletionInTrie(mutator, deletionTime);
        }

        @Override
        public void add(RangeTombstone range)
        {
            assertNotBuilt();
            putRangeDeletionInTrie(mutator,
                                   metadata.comparator.asByteComparable(range.deletedSlice().start()),
                                   metadata.comparator.asByteComparable(range.deletedSlice().end()),
                                   range.deletionTime());
        }

        @Override
        public DecoratedKey partitionKey()
        {
            return key;
        }

        @Override
        public TableMetadata metadata()
        {
            return metadata;
        }

        @Override
        public TriePartitionUpdate build()
        {
            assertNotBuilt();
            isBuilt = true;
            return new TriePartitionUpdate(metadata,
                                           partitionKey(),
                                           columns,
                                           statsCollector.get(),
                                           rowCountIncludingStatic,
                                           tombstoneCount,
                                           Ints.saturatedCast(dataSize),
                                           trie);
        }

        /** Merge in live data from the update trie. This can be various markers, liveness info or cells. */
        private Object mergeIncomingData(Object existing, Object update)
        {
            if (update instanceof Cell)
            {
                Cell<?> updateCell = (Cell<?>) update;
                Cell<?> existingCell = (Cell<?>) existing; // existing must be either null or a cell
                Cells.collectStats(updateCell, statsCollector);
                Cell<?> reconciled;
                if (existingCell == null)
                {
                    reconciled = updateCell;
                    dataSize += reconciled.dataSizeWithoutPath();
                }
                else
                {
                    reconciled = Cells.reconcile(existingCell, updateCell);
                    if (reconciled != existingCell)
                        dataSize += reconciled.dataSizeWithoutPath() - existingCell.dataSizeWithoutPath();
                }
                return reconciled;
            }
            else if (update == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                assert existing == null || existing == TrieBackedRow.COMPLEX_COLUMN_MARKER;
                return update;
            }
            else if (update instanceof LivenessInfo)
            {
                LivenessInfo rowUpdate = (LivenessInfo) update;
                LivenessInfo existingRow = (LivenessInfo) existing; // existing must be either null or LivenessIndo
                statsCollector.update(rowUpdate);
                LivenessInfo reconciled;

                if (existingRow == null)
                {
                    ++rowCountIncludingStatic;
                    dataSize += rowUpdate.dataSize();
                    reconciled = rowUpdate;
                }
                else
                {
                    reconciled = LivenessInfo.merge(existingRow, rowUpdate);
                    dataSize = reconciled.dataSize() - existingRow.dataSize();
                }
                return reconciled;
            }
            else if (update instanceof PartitionMarker)
            {
                assert update == PARTITION_MARKER;
                assert existing == null || existing == PARTITION_MARKER;
                return PARTITION_MARKER;
            }

            throw new AssertionError("Unknown data in trie: " + update);
        }

        /** Apply an existing tombstone to incoming data before merging that data in the trie. */
        private Object applyExistingTombstoneToIncomingRow(TrieTombstoneMarker marker, Object o)
        {
            // This is done before merging the data; we will reflect size changes when the data is merged if it survives.
            return applyTombstone(marker, o, false);
        }

        /** Apply an incoming tombstone to existing data, possibly removing it from the trie. */
        private Object applyIncomingTombstone(Object o, TrieTombstoneMarker marker)
        {
            return applyTombstone(marker, o, true);
        }

        private Object applyTombstone(TrieTombstoneMarker marker, Object o, boolean updateDataSize)
        {
            DeletionTime deletion = marker.applicableToPointForward();
            if (deletion == null)
                return o;

            if (o instanceof Cell)
            {
                Cell<?> cell = (Cell<?>) o;
                if (!deletion.deletes(cell))
                    return o;
                if (updateDataSize)
                    dataSize -= cell.dataSizeWithoutPath();
                return null;
            }
            else if (o == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            {
                return o;
            }
            else if (o instanceof LivenessInfo)
            {
                LivenessInfo info = (LivenessInfo) o;
                if (!deletion.deletes(info))
                    return o;

                if (updateDataSize)
                    dataSize -= info.dataSize();
                return LivenessInfo.EMPTY;
            }
            else if (o instanceof PartitionMarker)
            {
                return o;
            }
            throw new AssertionError("Unknown data in trie: " + o);
        }

        /**
         * Merge an incoming tombstone with existing deletions.
         * This will be called for all boundary tombstones in the update, but also for all existing boundaries that are
         * covered by an incoming range.
         */
        private TrieTombstoneMarker mergeTombstones(TrieTombstoneMarker existing, @NotNull TrieTombstoneMarker update)
        {
            updateStats(update);
            if (existing == null)
            {
                // We are adding a new tombstone. We are counting tombstones on the row level, so ones that introduce
                // or close column deletions should not count.
                // We will only count one of the sides as we want to increase the count by one for each pair.
                if (startsRowDeletion(update))
                    ++tombstoneCount;
                return update;
            }
            else
            {
                TrieTombstoneMarker merged = update.mergeWith(existing);
                int hadTombstone = startsRowDeletion(existing) ? 1 : 0;
                int hasTombstone = merged != null && startsRowDeletion(merged) ? 1 : 0;
                tombstoneCount += hasTombstone - hadTombstone;
                return merged;
            }
        }

        private void updateStats(TrieTombstoneMarker update)
        {
            // Only process the right sides of a boundary as every newly-introduced deletion will appear in one.
            if (!update.isBoundary())
                return;

            TrieTombstoneMarker.Covering rightSide = update.rightDeletion();
            if (rightSide != null)
                statsCollector.update(rightSide);
        }

        private void dropLevelMarker(Object o)
        {
            if (o == LivenessInfo.EMPTY)
                --rowCountIncludingStatic;
            // Dropping ineffective row markers does not change tombstoneCount
        }

        @Override
        public RegularAndStaticColumns columns()
        {
            return columns;
        }

        @Override
        public DeletionTime partitionLevelDeletion()
        {
            return TrieTombstoneMarker.applicableDeletionOrLiveAtRoot(trie);
        }

        @Override
        public String toString()
        {
            return "Builder{" +
                   "metadata=" + metadata +
                   ", key=" + key +
                   ", columns=" + columns +
                   '}';
        }
    }

    public static class TrieFactory implements PartitionUpdate.Factory
    {
        @Override
        public Row.Builder rowBuilder(Columns columns, boolean dataIsSorted)
        {
            return TrieBackedRow.builder(columns);
        }

        @Override
        public PartitionUpdate.Builder builder(TableMetadata metadata, DecoratedKey partitionKey, RegularAndStaticColumns columns, int initialRowCapacity)
        {
            return new TriePartitionUpdate.Builder(metadata, partitionKey, columns);
        }

        @Override
        public PartitionUpdate emptyUpdate(TableMetadata metadata, DecoratedKey partitionKey)
        {
            return TriePartitionUpdate.emptyUpdate(metadata, partitionKey);
        }

        @Override
        public PartitionUpdate singleRowUpdate(TableMetadata metadata, DecoratedKey valueKey, Row row)
        {
            return TriePartitionUpdate.singleRowUpdate(metadata, valueKey, row);
        }

        @Override
        public PartitionUpdate fullPartitionDelete(TableMetadata metadata, DecoratedKey key, long timestamp, long nowInSec)
        {
            return TriePartitionUpdate.fullPartitionDelete(metadata, key, timestamp, nowInSec);
        }

        @Override
        public PartitionUpdate fromIterator(UnfilteredRowIterator iterator)
        {
            return TriePartitionUpdate.fromIterator(iterator);
        }

        @Override
        public PartitionUpdate fromIterator(UnfilteredRowIterator iterator, ColumnFilter filter)
        {
            return TriePartitionUpdate.fromIterator(UnfilteredRowIterators.withOnlyQueriedData(iterator, filter));
        }
    }
}
