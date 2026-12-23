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
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Predicates;
import com.google.common.collect.Iterators;
import com.google.common.primitives.Ints;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionInfo;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.MutableDeletionInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.tries.InMemoryTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.btree.BTree;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * A trie-backed PartitionUpdate. Immutable.
 * <p>
 * Provides factories for simple variations (e.g. singleRowUpdate) and a mutable builder for constructing one.
 * The builder holds a mutable trie to which content may be added in any order, also taking care of
 * merging any duplicate rows, and keeping track of statistics and column coverage.
 */
public class TriePartitionUpdateStage2 extends TrieBackedPartitionStage2 implements PartitionUpdate
{
    protected static final Logger logger = LoggerFactory.getLogger(TriePartitionUpdateStage2.class);

    public static final Factory FACTORY = new TrieFactory();

    final int dataSize;
    /** The part of {@link #affectedColumnCount()} that comes from the rows. */
    final int rowsAffectedColumnCount;

    private TriePartitionUpdateStage2(TableMetadata metadata,
                                      DecoratedKey key,
                                      RegularAndStaticColumns columns,
                                      EncodingStats stats,
                                      int rowCountIncludingStatic,
                                      int dataSize,
                                      int rowsAffectedColumnCount,
                                      Trie<Object> trie,
                                      boolean canHaveShadowedData)
    {
        super(key, columns, stats, rowCountIncludingStatic, trie, metadata, canHaveShadowedData);
        this.dataSize = dataSize;
        this.rowsAffectedColumnCount = rowsAffectedColumnCount;
    }

    @Override
    public boolean equals(Object obj)
    {
        if (!(obj instanceof TriePartitionUpdateStage2))
            return false;

        TriePartitionUpdateStage2 that = (TriePartitionUpdateStage2) obj;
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

    private static InMemoryTrie<Object> newTrie(DeletionInfo deletion)
    {
        InMemoryTrie<Object> trie = InMemoryTrie.shortLived(BYTE_COMPARABLE_VERSION);
        try
        {
            trie.putRecursive(ByteComparable.EMPTY, deletion, NO_CONFLICT_RESOLVER);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return trie;
    }

    /**
     * Creates a empty immutable partition update.
     *
     * @param metadata the metadata for the created update.
     * @param key the partition key for the created update.
     *
     * @return the newly created empty (and immutable) update.
     */
    public static TriePartitionUpdateStage2 emptyUpdate(TableMetadata metadata, DecoratedKey key)
    {
        return new TriePartitionUpdateStage2(metadata,
                                             key,
                                             RegularAndStaticColumns.NONE,
                                             EncodingStats.NO_STATS,
                                             0,
                                             0,
                                             0,
                                             newTrie(MutableDeletionInfo.live()),
                                             false);
    }

    /**
     * Creates an immutable partition update that entirely deletes a given partition.
     *
     * @param metadata the metadata for the created update.
     * @param key the partition key for the partition that the created update should delete.
     * @param timestamp the timestamp for the deletion.
     * @param nowInSec the current time in seconds to use as local deletion time for the partition deletion.
     *
     * @return the newly created partition deletion update.
     */
    public static TriePartitionUpdateStage2 fullPartitionDelete(TableMetadata metadata, DecoratedKey key, long timestamp, long nowInSec)
    {
        MutableDeletionInfo deletion = new MutableDeletionInfo(timestamp, nowInSec);
        return new TriePartitionUpdateStage2(metadata,
                                             key,
                                             RegularAndStaticColumns.NONE,
                                             new EncodingStats(timestamp, nowInSec, LivenessInfo.NO_TTL),
                                             0,
                                             0,
                                             0,
                                             newTrie(deletion),
                                             false);
    }

    /**
     * Creates an immutable partition update that contains a single row update.
     *
     * @param metadata the metadata for the created update.
     * @param key the partition key for the partition to update.
     * @param row the row for the update, may be a regular or static row and cannot be null.
     *
     * @return the newly created partition update containing only {@code row}.
     */
    public static TriePartitionUpdateStage2 singleRowUpdate(TableMetadata metadata, DecoratedKey key, Row row)
    {
        EncodingStats stats = row.isEmpty() ? EncodingStats.NO_STATS : EncodingStats.Collector.forRow(row);
        InMemoryTrie<Object> trie = newTrie(DeletionInfo.LIVE);

        RegularAndStaticColumns columns;
        if (row.isStatic())
            columns = new RegularAndStaticColumns(Columns.from(row.columns()), Columns.NONE);
        else
            columns = new RegularAndStaticColumns(Columns.NONE, Columns.from(row.columns()));

        RowData data;
        try
        {
            data = putInTrie(metadata.comparator, useRecursive(metadata.comparator), trie, row);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }

        return new TriePartitionUpdateStage2(metadata, key, columns, stats, 1, row.dataSize(), affectedColumnCount(data, metadata), trie, false);
    }

    /**
     * Creates an immutable partition update that contains a single row update.
     *
     * @param metadata the metadata for the created update.
     * @param key the partition key for the partition to update.
     * @param row the row for the update.
     *
     * @return the newly created partition update containing only {@code row}.
     */
    public static TriePartitionUpdateStage2 singleRowUpdate(TableMetadata metadata, ByteBuffer key, Row row)
    {
        return singleRowUpdate(metadata, metadata.partitioner.decorateKey(key), row);
    }

    /**
     * Turns the given iterator into an update.
     *
     * @param iterator the iterator to turn into updates.
     *
     * Warning: this method does not close the provided iterator, it is up to
     * the caller to close it.
     */
    @SuppressWarnings("resource")
    public static TriePartitionUpdateStage2 fromIterator(UnfilteredRowIterator iterator)
    {
        ContentBuilder builder = build(iterator, true);

        return new TriePartitionUpdateStage2(iterator.metadata(),
                                             iterator.partitionKey(),
                                             iterator.columns(),
                                             iterator.stats(),
                                             builder.rowCountIncludingStatic(),
                                             builder.dataSize(),
                                             builder.rowsAffectedColumnCount(),
                                             builder.trie(),
                                             false);
    }

    public static TriePartitionUpdateStage2 asTrieUpdate(PartitionUpdate update)
    {
        if (update instanceof TriePartitionUpdateStage2)
            return (TriePartitionUpdateStage2) update;

        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            return fromIterator(iterator);
        }
    }

    public static Trie<Object> asMergableTrie(PartitionUpdate update)
    {
        return asTrieUpdate(update).trie.prefixedBy(update.partitionKey());
    }

    /**
     * Modify this update to set every timestamp for live data to {@code newTimestamp} and
     * every deletion timestamp to {@code newTimestamp - 1}.
     *
     * There is no reason to use that except on the Paxos code path, where we need to ensure that
     * anything inserted uses the ballot timestamp (to respect the order of updates decided by
     * the Paxos algorithm). We use {@code newTimestamp - 1} for deletions because tombstones
     * always win on timestamp equality and we don't want to delete our own insertions
     * (typically, when we overwrite a collection, we first set a complex deletion to delete the
     * previous collection before adding new elements. If we were to set that complex deletion
     * to the same timestamp that the new elements, it would delete those elements). And since
     * tombstones always wins on timestamp equality, using -1 guarantees our deletion will still
     * delete anything from a previous update.
     */
    @Override
    public TriePartitionUpdateStage2 withUpdatedTimestamps(long newTimestamp)
    {

        InMemoryTrie<Object> t = InMemoryTrie.shortLived(BYTE_COMPARABLE_VERSION);
        try
        {
            t.apply(trie, new InMemoryTrie.UpsertTransformer<Object, Object>()
            {
                public Object apply(Object shouldBeNull, Object o)
                {
                    assert shouldBeNull == null;
                    if (o instanceof RowData)
                        return applyRowData((RowData) o);
                    else
                        return applyDeletion((DeletionInfo) o);
                }

                public RowData applyRowData(RowData update)
                {
                    LivenessInfo newInfo = update.livenessInfo.isEmpty()
                                           ? update.livenessInfo
                                           : update.livenessInfo.withUpdatedTimestamp(newTimestamp);
                    DeletionTime newDeletion = update.deletion.isLive()
                                               ? DeletionTime.LIVE
                                               : DeletionTime.build(newTimestamp - 1, update.deletion.localDeletionTime());

                    return new RowData(BTree.transformAndFilter(update.columnsBTree,
                                                                (ColumnData cd) -> cd.updateAllTimestamp(newTimestamp)),
                                       newInfo, newDeletion);
                }

                public DeletionInfo applyDeletion(DeletionInfo update)
                {
                    if (update.isLive())
                        return update;

                    MutableDeletionInfo mdi = update.mutableCopy();
                    mdi.updateAllTimestamp(newTimestamp - 1);
                    return mdi;
                }
            }, Predicates.alwaysFalse());
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new AssertionError(e);
        }
        return new TriePartitionUpdateStage2(metadata, partitionKey, columns, stats, rowCountIncludingStatic, dataSize, rowsAffectedColumnCount, t, canHaveShadowedData);
    }

    /**
     * The number of "operations" contained in the update.
     * <p>
     * This is used by {@code Memtable} to approximate how much work this update does. In practice, this
     * count how many rows are updated and how many ranges are deleted by the partition update.
     *
     * @return the number of "operations" performed by the update.
     */
    @Override
    public int operationCount()
    {
        return rowCountIncludingStatic
             + deletionInfo().rangeCount()
             + (deletionInfo().getPartitionDeletion().isLive() ? 0 : 1);
    }

    @Override
    public int affectedRowCount()
    {
        DeletionInfo deletionInfo = deletionInfo();
        // If there is a partition-level deletion, we intend to delete at least one row.
        if (!deletionInfo.getPartitionDeletion().isLive())
            return 1;

        return rowCountIncludingStatic + (deletionInfo.hasRanges() ? deletionInfo.rangeCount() : 0);
    }

    @Override
    public int affectedColumnCount()
    {
        DeletionInfo deletionInfo = deletionInfo();
        // If there is a partition-level deletion, we intend to delete at least the columns of one row.
        if (!deletionInfo.getPartitionDeletion().isLive())
            return metadata().regularAndStaticColumns().size();

        int count = deletionInfo.hasRanges() ? deletionInfo.rangeCount() * metadata().regularColumns().size() : 0;
        return count + rowsAffectedColumnCount;
    }

    /**
     * The size of the data contained in this update.
     *
     * @return the size of the data contained in this update.
     */
    @Override
    public int dataSize()
    {
        return dataSize;
    }

    /**
     * The size of the data contained in this update.
     *
     * @return the size of the data contained in this update.
     */
    @Override
    public long unsharedHeapSize()
    {
        assert trie instanceof InMemoryTrie;
        InMemoryTrie<Object> inMemoryTrie = (InMemoryTrie<Object>) trie;
        long heapSize = inMemoryTrie.usedSizeOnHeap();
        for (Object o : inMemoryTrie.values())
        {
            if (o instanceof RowData)
                heapSize += ((RowData) o).unsharedHeapSizeExcludingData();
            else
                heapSize += ((DeletionInfo) o).unsharedHeapSize();
        }
        return heapSize;
    }

    /**
     * Validates the data contained in this update.
     *
     * @throws org.apache.cassandra.serializers.MarshalException if some of the data contained in this update is corrupted.
     */
    @Override
    public void validate()
    {
        for (Iterator<Row> it = rowsIncludingStatic(); it.hasNext();)
        {
            Row row = it.next();
            metadata().comparator.validate(row.clustering());
            for (ColumnData cd : row)
                cd.validate();
        }
    }

    /**
     * The maximum timestamp used in this update.
     *
     * @return the maximum timestamp used in this update.
     */
    @Override
    public long maxTimestamp()
    {
        long maxTimestamp = deletionInfo().maxTimestamp();
        for (Iterator<Row> it = rowsIncludingStatic(); it.hasNext();)
            maxTimestamp = Math.max(maxTimestamp, Rows.collectMaxTimestamp(it.next()));

        return maxTimestamp;
    }

    /**
     * For an update on a counter table, returns a list containing a {@code CounterMark} for
     * every counter contained in the update.
     *
     * @return a list with counter marks for every counter in this update.
     */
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
        // Please read the warning in BTreeRow.setValue before using this method.
        BTreeRow row = (BTreeRow) mark.row();
        row.setValue(mark.column(), mark.path(), value);
    }

    @Override
    public PartitionUpdate withOnlyPresentColumns()
    {
        Set<ColumnMetadata> columnSet = new HashSet<>();

        for (Row row : rows())
            for (ColumnData column : row)
                columnSet.add(column.column());

        RegularAndStaticColumns columns = RegularAndStaticColumns.builder().addAll(columnSet).build();
        return new TriePartitionUpdateStage2(metadata, partitionKey, columns, stats, rowCountIncludingStatic, dataSize, rowsAffectedColumnCount, trie, false);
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
        private final MutableDeletionInfo deletionInfo;
        private final boolean canHaveShadowedData;
        private final RegularAndStaticColumns columns;
        private final InMemoryTrie<Object> trie = InMemoryTrie.shortLived(BYTE_COMPARABLE_VERSION);
        private final EncodingStats.Collector statsCollector = new EncodingStats.Collector();
        private final boolean useRecursive;
        private int rowCountIncludingStatic;
        private long dataSize;
        private int rowsAffectedColumnCount;

        public Builder(TableMetadata metadata,
                       DecoratedKey key,
                       RegularAndStaticColumns columns)
        {
            this(metadata, key, columns, true, Rows.EMPTY_STATIC_ROW, DeletionInfo.LIVE);
        }

        private Builder(TableMetadata metadata,
                        DecoratedKey key,
                        RegularAndStaticColumns columns,
                        boolean canHaveShadowedData,
                        Row staticRow,
                        DeletionInfo deletionInfo)
        {
            this.metadata = metadata;
            this.key = key;
            this.columns = columns;
            this.canHaveShadowedData = canHaveShadowedData;
            this.deletionInfo = deletionInfo.mutableCopy();
            useRecursive = useRecursive(metadata.comparator);
            rowCountIncludingStatic = 0;
            dataSize = 0;
            add(staticRow);
        }

        // This is wasteful, only to be used for testing.
        @VisibleForTesting
        public Builder(TriePartitionUpdateStage2 base)
        {
            this(base.metadata, base.partitionKey, base.columns(), base.canHaveShadowedData, Rows.EMPTY_STATIC_ROW, base.deletionInfo());
            for (Iterator<Row> it = base.rowsIncludingStatic(); it.hasNext();)
                add(it.next());
        }

        /**
         * Adds a row to this update.
         * <p>
         * There is no particular assumption made on the order of row added to a partition update. It is further
         * allowed to add the same row (more precisely, multiple row objects for the same clustering).
         * <p>
         * Note however that the columns contained in the added row must be a subset of the columns used when
         * creating this update.
         *
         * @param row the row to add.
         */
        public void add(Row row)
        {
            if (row.isEmpty())
                return;

            // this assert is expensive, and possibly of limited value; we should consider removing it
            // or introducing a new class of assertions for test purposes
            assert (row.isStatic() ? columns().statics : columns().regulars).containsAll(row.columns())
            : (row.isStatic() ? columns().statics : columns().regulars) + " is not superset of " + row.columns();

            try
            {
                trie.putSingleton(metadata.comparator.asByteComparable(row.clustering()),
                                  row,
                                  this::merge,
                                  useRecursive);
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new AssertionError(e);
            }
            Rows.collectStats(row, statsCollector);
        }

        public void addPartitionDeletion(DeletionTime deletionTime)
        {
            deletionInfo.add(deletionTime);
        }

        public void add(RangeTombstone range)
        {
            deletionInfo.add(range, metadata.comparator);
        }

        public DecoratedKey partitionKey()
        {
            return key;
        }

        public TableMetadata metadata()
        {
            return metadata;
        }

        public TriePartitionUpdateStage2 build()
        {
            try
            {
                trie.putRecursive(ByteComparable.EMPTY, deletionInfo, NO_CONFLICT_RESOLVER);
            }
            catch (TrieSpaceExhaustedException e)
            {
                throw new AssertionError(e);
            }
            deletionInfo.collectStats(statsCollector);
            TriePartitionUpdateStage2 pu = new TriePartitionUpdateStage2(metadata,
                                                                         partitionKey(),
                                                                         columns,
                                                                         statsCollector.get(),
                                                                         rowCountIncludingStatic,
                                                                         Ints.saturatedCast(dataSize),
                                                                         rowsAffectedColumnCount,
                                                                         trie,
                                                                         canHaveShadowedData);

            return pu;
        }

        RowData merge(Object existing, Row update)
        {
            if (existing != null)
            {
                // this is not expected to happen much, so going through toRow and the existing size is okay
                RowData rowData = (RowData) existing;
                update = Rows.merge(rowData.toRow(update.clustering()), update);
                dataSize += update.dataSize() - rowData.dataSize();
                rowsAffectedColumnCount -= affectedColumnCount(rowData, metadata);
            }
            else
            {
                ++rowCountIncludingStatic;
                dataSize += update.dataSize();
            }

            RowData data = rowToData(update);
            rowsAffectedColumnCount += affectedColumnCount(data, metadata);
            return data;
        }

        public RegularAndStaticColumns columns()
        {
            return columns;
        }

        public DeletionTime partitionLevelDeletion()
        {
            return deletionInfo.getPartitionDeletion();
        }

        @Override
        public String toString()
        {
            return "Builder{" +
                   "metadata=" + metadata +
                   ", key=" + key +
                   ", deletionInfo=" + deletionInfo +
                   ", canHaveShadowedData=" + canHaveShadowedData +
                   ", columns=" + columns +
                   '}';
        }
    }

    public static class TrieFactory implements PartitionUpdate.Factory
    {
        @Override
        public Row.Builder rowBuilder(Columns columns, boolean dataIsSorted)
        {
            return dataIsSorted ? BTreeRow.sortedBuilder() : BTreeRow.unsortedBuilder();
        }

        @Override
        public PartitionUpdate.Builder builder(TableMetadata metadata, DecoratedKey partitionKey, RegularAndStaticColumns columns, int initialRowCapacity)
        {
            return new TriePartitionUpdateStage2.Builder(metadata, partitionKey, columns);
        }

        @Override
        public PartitionUpdate emptyUpdate(TableMetadata metadata, DecoratedKey partitionKey)
        {
            return TriePartitionUpdateStage2.emptyUpdate(metadata, partitionKey);
        }

        @Override
        public PartitionUpdate singleRowUpdate(TableMetadata metadata, DecoratedKey valueKey, Row row)
        {
            return TriePartitionUpdateStage2.singleRowUpdate(metadata, valueKey, row);
        }

        @Override
        public PartitionUpdate fullPartitionDelete(TableMetadata metadata, DecoratedKey key, long timestamp, long nowInSec)
        {
            return TriePartitionUpdateStage2.fullPartitionDelete(metadata, key, timestamp, nowInSec);
        }

        @Override
        public PartitionUpdate fromIterator(UnfilteredRowIterator iterator)
        {
            return TriePartitionUpdateStage2.fromIterator(iterator);
        }

        @Override
        public PartitionUpdate fromIterator(UnfilteredRowIterator iterator, ColumnFilter filter)
        {
            return TriePartitionUpdateStage2.fromIterator(UnfilteredRowIterators.withOnlyQueriedData(iterator, filter));
        }
    }
}
