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

import java.util.Iterator;

import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.EntryStreamTrie;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;
import static org.apache.cassandra.db.partitions.TrieBackedPartition.PARTITION_MARKER;
import static org.apache.cassandra.db.tries.EntryStreamTrie.EXHAUSTED;
import static org.apache.cassandra.db.tries.EntryStreamTrie.HAS_CONTENT;
import static org.apache.cassandra.db.tries.EntryStreamTrie.HAS_DELETION;
import static org.apache.cassandra.db.tries.EntryStreamTrie.IS_DELETION_ROOT;
import static org.apache.cassandra.db.tries.EntryStreamTrie.IS_ON_RETURN_PATH;

/// Adapter for [UnfilteredPartitionIterator] to be used as the source of a trie.
/// Converts legacy data to the trie format on the fly.
///
/// Even though the stream we are given is supposed to have no self-deletions, it _can_ actually contain some
/// (e.g. cells deleted by a column deletion). As sorting this out does not cost us much, we always filter out
/// self-deletions.
///
/// The resulting cursor may have some unproductive markers (e.g. row-level markers) when it is not easy
/// or possible to check in advance if relevant child content is present (e.g. because of self-deletion).
class PartitionIteratorTrieStream implements EntryStreamTrie.EntryStream<Object, TrieTombstoneMarker>
{
    private enum Stage
    {
        GET_PARTITION,
        GET_FIRST_UNFILTERED,
        GET_UNFILTERED,
        GET_COLUMN,
        GET_COMPLEX_CELL
    }

    final TableMetadata metadata;
    final ClusteringComparator comparator;
    final UnfilteredPartitionIterator source;
    final long nowInSeconds;
    final Object2IntHashMap<ColumnIdentifier> columnIdsStatic;
    final Object2IntHashMap<ColumnIdentifier> columnIdsRegular;
    Object2IntHashMap<ColumnIdentifier> columnIds;

    /// Position of the end of the partition key in the composite trie key (i.e. length of the current partition key).
    /// Used to reset the path length when moving to another row in the same partition.
    int partitionKeyEndLength;
    UnfilteredRowIterator rowIterator;
    TrieTombstoneMarker.Covering partitionDeletion;
    boolean partitionHasDeletions;

    /// Position of the end of the clustering key in the composite trie key (i.e. length of partition key plus length of
    /// clustering key). Used to reset the path length when moving to another column in the row.
    int clusteringKeyEndLength;
    TrieTombstoneMarker.Covering rowDeletion;
    Iterator<ColumnData> columns;
    boolean rowHasDeletions;

    /// Position of the end of the column key in the composite trie key (i.e. length of partition key plus length of
    /// clustering key plus length of column id). Used to reset the path length when moving to another complex cell.
    int columnKeyEndLength;
    TrieTombstoneMarker.Covering columnDeletion;
    Iterator<Cell<?>> complexCells;

    /// Content selected to be presented by [#content].
    Object currentContent;
    /// Marker selected to be presented by [#deletion].
    TrieTombstoneMarker currentMarker;

    /// The deletion that is active on the row level (partition deletion or current active range tombstone).
    TrieTombstoneMarker.Covering activeRowLevelDeletion;

    Stage nextStage;

    PartitionIteratorTrieStream(UnfilteredPartitionIterator source, long nowInSeconds, Direction direction)
    {
        if (!direction.isForward())
            throw new IllegalArgumentException("Trie view conversion only works in forward direction.");

        this.metadata = source.metadata();
        this.comparator = metadata.comparator;
        this.nowInSeconds = nowInSeconds;
        this.columnIdsStatic = metadata.hasStaticColumns() ? TrieBackedRow.columnIdsMap(metadata.staticColumns()) : null;
        this.columnIdsRegular = TrieBackedRow.columnIdsMap(metadata.regularColumns());

        this.source = source;

        nextStage = Stage.GET_PARTITION;
        currentContent = null;
        currentMarker = null;
    }

    @Override
    public void close()
    {
        source.close();
    }

    @Override
    public Object content()
    {
        return currentContent;
    }

    @Override
    public TrieTombstoneMarker deletion()
    {
        return currentMarker;
    }


    @Override
    public int advance(EntryStreamTrie.BytesReceiver receiver)
    {
        while (true)
        {
            switch (nextStage)
            {
                case GET_COMPLEX_CELL:
                    if (complexCells.hasNext())
                        return issueComplexCell(complexCells.next(), receiver);

                    // no more cells, end the column
                    if (columnDeletion != rowDeletion)
                    {
                        receiver.resetPathLength(columnKeyEndLength);
                        return issueBoundary(columnDeletion, rowDeletion, null, IS_ON_RETURN_PATH, Stage.GET_COLUMN);
                    }
                    // else fall through to get the next
                case GET_COLUMN:
                    if (columns.hasNext())
                        return enterColumn(columns.next(), receiver);
                    // no more columns, end the row
                    if (rowHasDeletions)
                    {
                        // always add a row-level marker in the deletion branch
                        receiver.resetPathLength(clusteringKeyEndLength);
                        return issueBoundary(rowDeletion, activeRowLevelDeletion, TrieTombstoneMarker.LevelMarker.ROW, IS_ON_RETURN_PATH, Stage.GET_UNFILTERED);
                    }
                    // else fall through
                case GET_UNFILTERED:
                    if (rowIterator.hasNext())
                        return enterUnfiltered(rowIterator.next(), receiver);
                    // no more unfiltereds, end the partition
                    if (partitionDeletion != null)
                    {
                        receiver.resetPathLength(partitionKeyEndLength);
                        return issueBoundary(partitionDeletion, null, null, IS_ON_RETURN_PATH, Stage.GET_PARTITION);
                    }
                    // else fall through to get the next partition
                case GET_PARTITION:
                    if (source.hasNext())
                        return enterPartition(receiver);
                    // otherwise we are done; we could mark our state as exhausted, but we needn't bother as we won't be
                    // called again
                    return EXHAUSTED;
                case GET_FIRST_UNFILTERED:
                    Row staticRow = rowIterator.staticRow();
                    if (!staticRow.isEmpty())
                        return enterUnfiltered(staticRow, receiver);
                    nextStage = Stage.GET_UNFILTERED;
            }
        }
    }

    int enterPartition(EntryStreamTrie.BytesReceiver receiver)
    {
        rowIterator = source.next();
        DeletionTime deletion = rowIterator.partitionLevelDeletion();
        receiver.resetPathLength(0);
        partitionKeyEndLength = receiver.addPathBytes(rowIterator.partitionKey().asComparableBytes(BYTE_COMPARABLE_VERSION));
        int features = HAS_CONTENT;
        currentContent = PARTITION_MARKER;

        // Updates made without collecting statistics have NO_STATS, which does not tell if they have deletions.
        EncodingStats stats = rowIterator.stats();
        long minLocalDeletionTime = stats.getMinLocalDeletionTime();
        boolean partitionHasDeletions = minLocalDeletionTime <= nowInSeconds ||
                                        minLocalDeletionTime == CellData.INVALID_DELETION_TIME ||
                                        stats == EncodingStats.NO_STATS;
        if (partitionHasDeletions)
            features |= IS_DELETION_ROOT;
        this.partitionHasDeletions = partitionHasDeletions;

        if (!deletion.isLive())
        {
            verifyInDeletionBranch(deletion);
            activeRowLevelDeletion = partitionDeletion = TrieTombstoneMarker.covering(deletion, TrieTombstoneMarker.Kind.PARTITION);
            currentMarker = makeBoundary(null, partitionDeletion, null);
            features |= HAS_DELETION;
        }
        else
        {
            activeRowLevelDeletion = partitionDeletion = null;
            currentMarker = null;
        }
        nextStage = Stage.GET_FIRST_UNFILTERED;
        return features;
    }

    private void verifyInDeletionBranch(Object deletion)
    {
        if (!partitionHasDeletions)
            throw new IllegalStateException("Deletion reported in a partition without deletions: " + deletion);
    }

    int enterUnfiltered(Unfiltered unfiltered, EntryStreamTrie.BytesReceiver receiver)
    {
        receiver.resetPathLength(partitionKeyEndLength);
        clusteringKeyEndLength = receiver.addPathBytes(comparator.asByteComparable(unfiltered.clustering()).asComparableBytes(BYTE_COMPARABLE_VERSION));
        if (unfiltered.isRow())
            return enterRow((Row) unfiltered);
        else
            return processRangeTombstone((RangeTombstoneMarker) unfiltered);
    }

    private int enterRow(Row row)
    {
        rowHasDeletions = row.hasDeletion(nowInSeconds);
        columnIds = row.isStatic() ? columnIdsStatic : columnIdsRegular;
        columns = row.iterator();
        int features = 0;
        if (rowHasDeletions)
        {
            verifyInDeletionBranch(row);
            Row.Deletion deletion = row.deletion();
            if (supersedes(deletion.time(), activeRowLevelDeletion))
                rowDeletion = TrieTombstoneMarker.covering(deletion.time(), TrieTombstoneMarker.Kind.ROW);
            else
                rowDeletion = activeRowLevelDeletion;

            currentMarker = makeBoundary(activeRowLevelDeletion, rowDeletion, TrieTombstoneMarker.LevelMarker.ROW);
            features |= HAS_DELETION;
        }
        else
        {
            currentMarker = null;
            rowDeletion = activeRowLevelDeletion;
        }
        var liveness = row.primaryKeyLivenessInfo();
        if (rowDeletion != null && rowDeletion.deletes(liveness))
            liveness = LivenessInfo.EMPTY;
        if (!liveness.isEmpty() || columns.hasNext())
        {
            currentContent = liveness;
            features |= HAS_CONTENT;
        }
        else
            currentContent = null;

        nextStage = Stage.GET_COLUMN;
        return features;
    }

    private int enterColumn(ColumnData columnData, EntryStreamTrie.BytesReceiver receiver)
    {
        ColumnMetadata column = columnData.column();
        receiver.resetPathLength(clusteringKeyEndLength);
        columnKeyEndLength = receiver.addPathBytes(TrieBackedRow.columnKeyAsByteSource(columnIds, column));
        if (!column.isComplex())
            return issueCell((Cell<?>) columnData, rowDeletion, Stage.GET_COLUMN);
        else
            return enterComplexColumn((ComplexColumnData) columnData);
    }

    private int enterComplexColumn(ComplexColumnData complexColumnData)
    {
        complexCells = complexColumnData.iterator();
        int features = 0;
        if (complexCells.hasNext())
        {
            features |= HAS_CONTENT;
            currentContent = TrieBackedRow.COMPLEX_COLUMN_MARKER;
        }
        else
            currentContent = null;

        DeletionTime deletion = complexColumnData.complexDeletion();
        if (supersedes(deletion, rowDeletion))
        {
            assert rowHasDeletions;
            columnDeletion = TrieTombstoneMarker.covering(deletion, TrieTombstoneMarker.Kind.COLUMN);
            currentMarker = makeBoundary(rowDeletion, columnDeletion, null);
            features |= HAS_DELETION;
        }
        else
        {
            columnDeletion = rowDeletion;
            currentMarker = null;
        }

        nextStage = Stage.GET_COMPLEX_CELL;
        return features;
    }

    private int issueComplexCell(Cell<?> cell, EntryStreamTrie.BytesReceiver receiver)
    {
        receiver.resetPathLength(columnKeyEndLength);
        receiver.addPathBytes(TrieBackedRow.cellPathKey(cell.column(), cell.path(), BYTE_COMPARABLE_VERSION));
        return issueCell(cell, columnDeletion, Stage.GET_COMPLEX_CELL);
    }

    private int issueCell(Cell<?> cell, TrieTombstoneMarker.Covering applicableDeletion, Stage moveToStage)
    {
        if (applicableDeletion != null && applicableDeletion.deletes(cell))
            return 0;
        currentContent = cell;
        currentMarker = null;
        nextStage = moveToStage;
        return HAS_CONTENT;
    }

    private TrieTombstoneMarker makeBoundary(TrieTombstoneMarker.Covering before, TrieTombstoneMarker.Covering after, TrieTombstoneMarker.LevelMarker levelMarkerIfAny)
    {
        if (before == after && levelMarkerIfAny == null)
            return null;
        return TrieTombstoneMarker.make(before, after, levelMarkerIfAny);
    }

    private int issueBoundary(TrieTombstoneMarker.Covering prev, TrieTombstoneMarker.Covering next, TrieTombstoneMarker.LevelMarker levelMarkerIfAny, int returnPathBit, Stage moveToStage)
    {
        currentContent = null;
        currentMarker = makeBoundary(prev, next, levelMarkerIfAny);
        nextStage = moveToStage;
        return HAS_DELETION | returnPathBit;
    }

    private int processRangeTombstone(RangeTombstoneMarker marker)
    {
        verifyInDeletionBranch(marker);

        if (activeRowLevelDeletion != partitionDeletion)
            assert activeRowLevelDeletion.equals(marker.closeDeletionTime(false)) : "Mismatched range markers. Expected " + activeRowLevelDeletion + " got " + marker.closeDeletionTime(false);

        TrieTombstoneMarker.Covering prevRange = activeRowLevelDeletion;
        DeletionTime newRange = marker.isOpen(false) ? marker.openDeletionTime(false) : null;
        if (supersedes(newRange, partitionDeletion))
            activeRowLevelDeletion = TrieTombstoneMarker.covering(marker.openDeletionTime(false), TrieTombstoneMarker.Kind.RANGE);
        else
            activeRowLevelDeletion = partitionDeletion;
        // prevRange and activeRowLevelDeletion may now become the same. If so, the call below will report null.
        return issueBoundary(prevRange, activeRowLevelDeletion, null, 0, Stage.GET_UNFILTERED);
    }

    private static boolean supersedes(DeletionTime a, DeletionTime b)
    {
        if (a == null || a.isLive())
            return false;
        if (b == null)
            return true;
        return a.supersedes(b);
    }
}
