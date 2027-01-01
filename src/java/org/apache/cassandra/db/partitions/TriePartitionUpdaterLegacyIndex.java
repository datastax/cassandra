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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.db.memtable.TrieCellData;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.TrieEntriesWalker;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.memtable.TrieMemtable.PartitionData;

/// The function we provide to the trie utilities to perform any partition and row inserts and updates when a legacy
/// secondary index is in use. This builds on the plain [TriePartitionUpdater] and prepares legacy interpretations of
/// the changes for the indexing calls.
///
/// The trie deletes the existing data of a whole partition first, then merges its deletions, and only then adds the new
/// data. An index must see one update of a row that has both, because it would miss the row after the removal of a value
/// that the update writes again. The changes that the deletions make to a row which the update also has data for are kept in
/// a [ChangedRow] until this data comes.
public final class TriePartitionUpdaterLegacyIndex extends TriePartitionUpdater
{
    private UpdateTransaction indexer;
    private TableMetadata metadata;
    /// When a tombstone boundary opens a range, we store the position here to report a range tombstone when it closes.
    ///
    /// Cleared to null when the range is closed. Since all ranges must be closed, this cannot retain a reference at the
    /// end of a mutation.
    private ClusteringBound<byte[]> rangeTombstoneOpenPosition;
    /// The depth at which we saw the root of the current partition. Used to obtain clustering keys of modified rows.
    private int currentPartitionDepth;
    /// The depth at which we saw the root of the current row. Used to obtain cell columns and paths.
    ///
    /// Set when we pass through a row marker ([LivenessInfo] or [TrieTombstoneMarker.LevelMarker.ROW]), which always
    /// happens before seeing any of the columns and cells of the update.
    private int currentRowDepth;
    /// The column set for the current row (differs for static rows)
    ///
    /// Set when we pass through a row marker ([LivenessInfo] or [TrieTombstoneMarker.LevelMarker.ROW]), which always
    /// happens before seeing any of the columns and cells of the update.
    private Columns currentColumns;
    /// The update that is being merged.
    private DeletionAwareTrie<Object, TrieTombstoneMarker> update;
    /// The paths in the partition of the rows that the update has data for, in order. Null until a deletion needs them.
    @Nullable
    private List<byte[]> updatedRows;
    /// For each of these rows what the deletions of the update change before the data comes, or null if nothing.
    private ChangedRow[] changedRows;
    /// The one of these rows that the deletions are being applied to. Null if the update has no data for the row.
    @Nullable
    private ChangedRow deletedRow;
    /// The one of these rows whose data is being merged.
    @Nullable
    private ChangedRow mergedRow;

    public TriePartitionUpdaterLegacyIndex(TrieMemtable.MemtableShard owner,
                                           InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> data,
                                           TableMetadata metadata)
    {
        super(owner, data);
        this.metadata = metadata;
    }

    /// Set the update transaction to use
    public void setIndexContext(UpdateTransaction indexer)
    {
        this.indexer = indexer;
        this.rangeTombstoneOpenPosition = null;
        assert indexer != UpdateTransaction.NO_OP;
    }

    @Override
    public void mergeUpdate(DeletionAwareTrie<Object, TrieTombstoneMarker> update) throws TrieSpaceExhaustedException
    {
        this.update = update;
        try
        {
            super.mergeUpdate(update);
            finishMergedRow();
        }
        finally
        {
            this.update = null;
            updatedRows = null;
            changedRows = null;
            deletedRow = null;
            mergedRow = null;
        }
    }

    /// Returns where to keep the changes that deletions make to a row, or null if the update has no data for it.
    ///
    /// @param path the path of the row in the partition
    @Nullable
    private ChangedRow changedRow(byte[] path)
    {
        if (updatedRows == null)
        {
            updatedRows = update.contentOnlyTrie().processSkippingBranches(Direction.FORWARD,
                                                                           LivenessInfo.class::isInstance,
                                                                           new RowPaths(currentPartitionDepth));
            changedRows = new ChangedRow[updatedRows.size()];
        }
        int index = Collections.binarySearch(updatedRows, path, FastByteOperations::compareUnsigned);
        if (index < 0)
            return null;
        if (changedRows[index] == null)
            changedRows[index] = new ChangedRow();
        return changedRows[index];
    }

    private void startChangedRow(Clustering<?> clustering, ChangedRow row, @Nullable LivenessInfo existing, LivenessInfo updated)
    {
        if (existing == null && !row.existingDeletion.isLive())
            existing = LivenessInfo.EMPTY;
        row.isInsert = existing == null;
        indexer.startRow(clustering, existing, row.existingDeletion, updated, row.updatedDeletion);
    }

    private void finishMergedRow()
    {
        if (mergedRow != null)
            mergedRow.reportUpTo(null);
        mergedRow = null;
    }

    @Override
    public TrieTombstoneMarker mergeMarkers(@Nullable TrieTombstoneMarker existing, TrieTombstoneMarker update)
    {
        TrieTombstoneMarker merged = super.mergeMarkers(existing, update);
        if (merged == null)
            return null; // Note: Row markers always survive deletions and this path will never be reached for them.

        if (merged.hasLevelMarker(TrieTombstoneMarker.LevelMarker.ROW))
            processRowDeletionUpdate(existing != null ? existing.applicableToPointForward() : null,
                                     merged.applicableToPointForward());
        else if (update.isBoundary())
        {
            // Report the incoming deletion as given, including the complex deletion passed to onComplexColumnDeletion.
            // The merged marker also carries existing deletions, whose own boundaries come here with a covering
            // update and are not reported, so its sides would not pair up.
            processMarkerBoundary(update);
        }

        return merged;
    }

    private void processRowDeletionUpdate(TrieTombstoneMarker.Covering existing, TrieTombstoneMarker.Covering updated)
    {
        byte[] path = mutator.getDeletionBranchKeyBytes();
        Clustering<?> clustering = clusteringFromPath(path);
        deletedRow = changedRow(path);
        if (deletedRow != null)
        {
            deletedRow.setDeletions(rowDeletion(existing), rowDeletion(updated));
        }
        else
        {
            Row.Deletion updatedDeletion = updated != null ? Row.Deletion.regular(updated) : Row.Deletion.LIVE;
            if (existing == null)
                indexer.startRow(clustering, null, null, LivenessInfo.EMPTY, updatedDeletion);
            else
                indexer.startRow(clustering, LivenessInfo.EMPTY, Row.Deletion.regular(existing), LivenessInfo.EMPTY, updatedDeletion);
        }

        currentRowDepth = mutator.getDeletionBranchDepth();
        currentColumns = metadata.regularAndStaticColumns().columns(clustering == Clustering.STATIC_CLUSTERING);
    }

    /// The deletion as that of a row. Range and partition deletions aren't, they are reported on their own.
    private static Row.Deletion rowDeletion(@Nullable TrieTombstoneMarker.Covering deletion)
    {
        return deletion != null && deletion.deletionKind() == TrieTombstoneMarker.Kind.ROW ? Row.Deletion.regular(deletion)
                                                                                         : Row.Deletion.LIVE;
    }

    private void processMarkerBoundary(TrieTombstoneMarker update)
    {
        TrieTombstoneMarker.Covering leftSide = update.leftDeletion();
        TrieTombstoneMarker.Covering rightSide = update.rightDeletion();
        TrieTombstoneMarker.Kind leftKind = leftSide != null ? leftSide.deletionKind() : null;
        TrieTombstoneMarker.Kind rightKind = rightSide != null ? rightSide.deletionKind() : null;

        // We need to report column deletions. Do so by issuing it on the open side.
        // Indexer ignores existing deletions, so we don't need to report them here.
        if (rightKind == TrieTombstoneMarker.Kind.COLUMN)
        {
            byte[] cellPath = mutator.getDeletionBranchKeyBytes(currentRowDepth);
            ColumnMetadata column = TrieBackedRow.columnMetadataFromPath(cellPath, cellPath.length, currentColumns);
            if (deletedRow != null)
                deletedRow.add(new ColumnDeletion(cellPath, column, rightSide));
            else
                indexer.onComplexColumnDeletion(column, rightSide);
            return;
        }
        // For range tombstones, we should only report when they start and stop. This means ignoring all switches
        // that include a lower-level change.
        if (leftKind == TrieTombstoneMarker.Kind.COLUMN)
            return;

        // The update's row deletion can be on the other side of one of its newer column deletions, handled above. It
        // was reported with the row's level marker, which every other row deletion boundary carries.
        assert leftKind != TrieTombstoneMarker.Kind.ROW && rightKind != TrieTombstoneMarker.Kind.ROW
            : "Row deletion without row level marker: " + update;

        // We should also skip the sides that switch to or from the partition deletion.
        if (leftKind == TrieTombstoneMarker.Kind.PARTITION)
            leftSide = null;
        if (rightKind == TrieTombstoneMarker.Kind.PARTITION)
            rightSide = null;

        if (leftSide != null || rightSide != null)
            processRangeTombstoneMarker(leftSide, rightSide);
    }

    private void processRangeTombstoneMarker(TrieTombstoneMarker.Covering leftSide, TrieTombstoneMarker.Covering rightSide)
    {
        ByteComparable deletionBranchKey = byteComparableForCurrentDeletionBranchKey();
        if (rangeTombstoneOpenPosition != null)
        {
            // We have an active range. The incoming marker's left side must close it. Combine with the start
            // position to form the tombstone range we report to the indexer.
            assert leftSide != null; // open markers are always closed
            ClusteringBound<?> bound = metadata.comparator.boundFromByteComparable(
                ByteArrayAccessor.instance,
                deletionBranchKey,
                true);
            indexer.onRangeTombstone(new RangeTombstone(Slice.make(rangeTombstoneOpenPosition,
                                                                   bound),
                                                        leftSide));
        }
        else
            assert leftSide == null;

        if (rightSide != null)
        {
            // The right side of the marker tells us if this boundary opens a new deletion. If so, store the
            // position to report the range when it closes.
            // Note: we don't need to save the deletion time as the closing side will repeat it.
            rangeTombstoneOpenPosition = metadata.comparator.boundFromByteComparable(
                ByteArrayAccessor.instance,
                deletionBranchKey,
                false);
        }
        else
            rangeTombstoneOpenPosition = null;
    }

    @Override
    Object applyIncomingMarker(Object existingContent, TrieTombstoneMarker updateMarker)
    {
        // We override this to make sure we mark the row start when we start deleting from it, so that we can report
        // all removed cells. Note that if any cells are deleted this will always be called with `LevelMarker.ROW`,
        // possibly with null `applicableToPointForward`.
        if (existingContent instanceof LivenessInfo)
            return applyRowDeletionMarker((LivenessInfo) existingContent, updateMarker);
        else
            return super.applyIncomingMarker(existingContent, updateMarker);
    }

    @Override
    protected CellData<?, ?> applyCellDeletion(CellData<?, ?> existingContent, DeletionTime deletion)
    {
        CellData<?, ?> mergedCellData = super.applyCellDeletion(existingContent, deletion);
        if (mergedCellData == existingContent)
            return mergedCellData;

        byte[] cellPath = mutator.getCurrentKeyBytes(currentRowDepth);
        Cell<?> existingAsCell = TrieBackedRow.cellFromCellData(existingContent, cellPath, cellPath.length, currentColumns);
        assert mergedCellData == null;
        if (deletedRow != null)
            deletedRow.add(new RemovedCell(cellPath, existingAsCell));
        else
            indexer.onCellUpdate(existingAsCell, null);
        return mergedCellData;
    }

    public LivenessInfo applyRowDeletionMarker(LivenessInfo existing, TrieTombstoneMarker marker)
    {
        DeletionTime deletion = marker.applicableToPointForward();
        LivenessInfo mergedInfo = deletion != null ? super.applyRowDeletion(existing, deletion) : existing;
        byte[] path = mutator.getCurrentKeyBytes(currentPartitionDepth);
        Clustering<?> clustering = clusteringFromPath(path);
        // Note: Earlier memtable implementations do not apply range or partition deletions to rows.
        // To emulate this behaviour, we don't set the incoming deletion time to the row, resulting
        // in empty row for indexing, which is filtered out by the indexer.
        Row.Deletion updatedDeletion = marker.leftDeletion() != marker.rightDeletion() ? Row.Deletion.regular(deletion)
                                                                                      : Row.Deletion.LIVE;
        deletedRow = changedRow(path);
        if (deletedRow != null)
        {
            deletedRow.existingLiveness = existing;
            deletedRow.updatedDeletion = updatedDeletion;
        }
        else
            indexer.startRow(clustering, existing, Row.Deletion.LIVE, mergedInfo, updatedDeletion);

        currentRowDepth = mutator.currentDepth();
        currentColumns = metadata.regularAndStaticColumns().columns(clustering == Clustering.STATIC_CLUSTERING);
        return mergedInfo;
    }

    @Override
    Object applyPartitionDeletion(PartitionData existing, DeletionTime deletion)
    {
        indexer.onPartitionDeletion(deletion);
        return super.applyPartitionDeletion(existing, deletion);
    }

    @Override
    protected PartitionData mergePartitionMarkers(@Nullable PartitionData existing)
    {
        currentPartitionDepth = mutator.currentDepth();
        return super.mergePartitionMarkers(existing);
    }

    @Override
    LivenessInfo applyIncomingRowMarker(@Nullable LivenessInfo existing, LivenessInfo insert)
    {
        byte[] path = mutator.getCurrentKeyBytes(currentPartitionDepth);
        Clustering<?> clustering = clusteringFromPath(path);
        LivenessInfo mergedInfo = super.applyIncomingRowMarker(existing, insert);
        finishMergedRow();
        if (updatedRows != null)
            mergedRow = changedRows[Collections.binarySearch(updatedRows, path, FastByteOperations::compareUnsigned)];
        if (mergedRow == null)
            indexer.startRow(clustering, existing, Row.Deletion.LIVE, mergedInfo, Row.Deletion.LIVE);
        else
            startChangedRow(clustering, mergedRow, mergedRow.existingLiveness != null ? mergedRow.existingLiveness : existing, mergedInfo);
        currentRowDepth = mutator.currentDepth();
        currentColumns = metadata.regularAndStaticColumns().columns(clustering == Clustering.STATIC_CLUSTERING);
        return mergedInfo;
    }

    @Override
    CellData<?, ?> applyCell(@Nullable TrieCellData existing, CellData<?, ?> update)
    {
        CellData<?, ?> mergedCellData = super.applyCell(existing, update);
        byte[] cellPath = mutator.getCurrentKeyBytes(currentRowDepth);
        Cell<?> existingAsCell = null;
        Cell<?> mergedAsCell = null;
        if (mergedCellData != null)
        {
            mergedAsCell = TrieBackedRow.cellFromCellData(mergedCellData, cellPath, cellPath.length, currentColumns);
            if (existing != null)
                existingAsCell = existing.toCell(mergedAsCell.column(), mergedAsCell.path());
        }
        else
        {
            assert existing != null;
            existingAsCell = TrieBackedRow.cellFromCellData(existing, cellPath, cellPath.length, currentColumns);
        }
        if (mergedRow != null)
        {
            Cell<?> removed = mergedRow.reportUpTo(cellPath);
            if (existingAsCell == null)
                existingAsCell = removed;
        }
        indexer.onCellUpdate(existingAsCell, mergedAsCell);

        return mergedCellData;
    }

    private ByteComparable byteComparableForCurrentDeletionBranchKey()
    {
        return ByteComparable.preencoded(mutator.byteComparableVersion(),
                                         mutator.getDeletionBranchKeyBytes());
    }

    /// @param path the path of a row in its partition
    private Clustering<?> clusteringFromPath(byte[] path)
    {
        return metadata.comparator.clusteringFromByteComparable(ByteArrayAccessor.instance,
                                                                ByteComparable.preencoded(mutator.byteComparableVersion(), path));
    }

    /// Collects the paths of the rows of an update in their partition.
    private static final class RowPaths extends TrieEntriesWalker<Object, List<byte[]>>
    {
        private final int partitionDepth;
        private final List<byte[]> paths = new ArrayList<>(1);

        private RowPaths(int partitionDepth)
        {
            this.partitionDepth = partitionDepth;
        }

        @Override
        protected void content(Object content, byte[] bytes, int byteLength)
        {
            paths.add(Arrays.copyOfRange(bytes, partitionDepth, byteLength));
        }

        @Override
        public List<byte[]> complete()
        {
            return paths;
        }
    }

    /// The changes that the deletions of an update make to a row.
    private final class ChangedRow
    {
        /// The liveness of the row before the update, or null if it had no data.
        @Nullable
        private LivenessInfo existingLiveness;
        private Row.Deletion existingDeletion = Row.Deletion.LIVE;
        private Row.Deletion updatedDeletion = Row.Deletion.LIVE;
        private boolean isInsert;
        /// In the order of their paths, as the trie is walked in this order.
        private List<ColumnDeletion> columnDeletions = Collections.emptyList();
        private List<RemovedCell> removedCells = Collections.emptyList();
        private int reportedDeletions;
        private int reportedCells;

        /// Called for the marker that opens the row, and for that which closes it, which has no deletions.
        private void setDeletions(Row.Deletion existing, Row.Deletion updated)
        {
            if (!existing.isLive())
                existingDeletion = existing;
            if (!updated.isLive())
                updatedDeletion = updated;
        }

        private void add(ColumnDeletion deletion)
        {
            if (columnDeletions.isEmpty())
                columnDeletions = new ArrayList<>(1);
            columnDeletions.add(deletion);
        }

        private void add(RemovedCell cell)
        {
            if (removedCells.isEmpty())
                removedCells = new ArrayList<>();
            removedCells.add(cell);
        }

        /// Reports the column deletions and the removed cells that come before the given path, or all if it is null.
        ///
        /// @return the removed cell with the given path, or null if there is none
        @Nullable
        private Cell<?> reportUpTo(@Nullable byte[] path)
        {
            for (; reportedDeletions < columnDeletions.size(); reportedDeletions++)
            {
                ColumnDeletion deletion = columnDeletions.get(reportedDeletions);
                if (path != null && FastByteOperations.compareUnsigned(deletion.path, path) > 0)
                    break;
                // The removed cells of an existing row tell what the deletion did
                if (isInsert)
                    indexer.onComplexColumnDeletion(deletion.column, deletion.deletion);
            }

            while (reportedCells < removedCells.size())
            {
                RemovedCell removed = removedCells.get(reportedCells);
                int cmp = path == null ? -1 : FastByteOperations.compareUnsigned(removed.path, path);
                if (cmp > 0)
                    break;
                reportedCells++;
                if (cmp == 0)
                    return removed.cell;
                indexer.onCellUpdate(removed.cell, null);
            }
            return null;
        }
    }

    private static final class ColumnDeletion
    {
        private final byte[] path;
        private final ColumnMetadata column;
        private final DeletionTime deletion;

        private ColumnDeletion(byte[] path, ColumnMetadata column, DeletionTime deletion)
        {
            this.path = path;
            this.column = column;
            this.deletion = deletion;
        }
    }

    private static final class RemovedCell
    {
        private final byte[] path;
        private final Cell<?> cell;

        private RemovedCell(byte[] path, Cell<?> cell)
        {
            this.path = path;
            this.cell = cell;
        }
    }
}
