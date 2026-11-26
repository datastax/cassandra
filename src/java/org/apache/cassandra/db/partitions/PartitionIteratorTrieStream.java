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
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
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
    final Object2IntHashMap<ColumnIdentifier> columnIdsStatic;
    final Object2IntHashMap<ColumnIdentifier> columnIdsRegular;
    Object2IntHashMap<ColumnIdentifier> columnIds;

    /// Position of the end of the partition key in the composite trie key (i.e. length of the current partition key).
    /// Used to reset the path length when moving to another row in the same partition.
    int partitionKeyEndLength;
    UnfilteredRowIterator rowIterator;
    TrieTombstoneMarker.Covering partitionDeletion;

    /// Position of the end of the clustering key in the composite trie key (i.e. length of partition key plus length of
    /// clustering key). Used to reset the path length when moving to another column in the row.
    int clusteringKeyEndLength;
    TrieTombstoneMarker.Covering rowDeletion;
    Iterator<ColumnData> columns;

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

    PartitionIteratorTrieStream(UnfilteredPartitionIterator source, Direction direction)
    {
        if (!direction.isForward())
            throw new IllegalArgumentException("Trie view conversion only works in forward direction.");

        this.metadata = source.metadata();
        this.comparator = metadata.comparator;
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
        switch (nextStage)
        {
            case GET_COMPLEX_CELL:
                if (complexCells.hasNext())
                    return issueComplexCell(complexCells.next(), receiver);

                // no more cells, end the column
                if (columnDeletion != null)
                {
                    receiver.resetPathLength(columnKeyEndLength);
                    return issueBoundary(columnDeletion, rowDeletion, null, IS_ON_RETURN_PATH, Stage.GET_COLUMN);
                }
                // else fall through to get the next
            case GET_COLUMN:
                if (columns.hasNext())
                    return enterColumn(columns.next(), receiver);
                // no more columns, end the row
                // always add a row-level marker in the deletion branch
                receiver.resetPathLength(clusteringKeyEndLength);
                return issueBoundary(rowDeletion, activeRowLevelDeletion, TrieTombstoneMarker.LevelMarker.ROW, IS_ON_RETURN_PATH, Stage.GET_UNFILTERED);
            case GET_FIRST_UNFILTERED:
                Row staticRow = rowIterator.staticRow();
                if (!staticRow.isEmpty())
                    return enterUnfiltered(staticRow, receiver);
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
        }
        throw new AssertionError();
    }

    int enterPartition(EntryStreamTrie.BytesReceiver receiver)
    {
        rowIterator = source.next();
        DeletionTime deletion = rowIterator.partitionLevelDeletion();
        receiver.resetPathLength(0);
        partitionKeyEndLength = receiver.addPathBytes(rowIterator.partitionKey().asComparableBytes(BYTE_COMPARABLE_VERSION));
        int features = HAS_CONTENT | IS_DELETION_ROOT;
        currentContent = PARTITION_MARKER;
        if (!deletion.isLive())
        {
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
        columnIds = row.isStatic() ? columnIdsStatic : columnIdsRegular;
        columns = row.iterator();
        Row.Deletion deletion = row.deletion();
        if (!deletion.isLive())
            rowDeletion = TrieTombstoneMarker.covering(deletion.time(), TrieTombstoneMarker.Kind.ROW);
        else
            rowDeletion = activeRowLevelDeletion;

        currentMarker = makeBoundary(activeRowLevelDeletion, rowDeletion, TrieTombstoneMarker.LevelMarker.ROW);
        currentContent = row.primaryKeyLivenessInfo();
        nextStage = Stage.GET_COLUMN;
        return HAS_CONTENT | HAS_DELETION;
    }

    private int enterColumn(ColumnData columnData, EntryStreamTrie.BytesReceiver receiver)
    {
        ColumnMetadata column = columnData.column();
        receiver.resetPathLength(clusteringKeyEndLength);
        columnKeyEndLength = receiver.addPathBytes(TrieBackedRow.columnKeyAsByteSource(columnIds, column));
        if (!column.isComplex())
            return issueCell((Cell<?>) columnData, Stage.GET_COLUMN);
        else
            return enterComplexColumn((ComplexColumnData) columnData);
    }

    private int enterComplexColumn(ComplexColumnData complexColumnData)
    {
        int features = HAS_CONTENT;
        complexCells = complexColumnData.iterator();
        DeletionTime deletion = complexColumnData.complexDeletion();
        if (!deletion.isLive())
        {
            columnDeletion = TrieTombstoneMarker.covering(deletion, TrieTombstoneMarker.Kind.COLUMN);
            currentMarker = makeBoundary(rowDeletion, columnDeletion, null);
            features |= HAS_DELETION;
        }
        else
        {
            columnDeletion = null;
            currentMarker = null;
        }

        currentContent = TrieBackedRow.COMPLEX_COLUMN_MARKER;
        nextStage = Stage.GET_COMPLEX_CELL;
        return features;
    }

    private int issueComplexCell(Cell<?> cell, EntryStreamTrie.BytesReceiver receiver)
    {
        receiver.resetPathLength(columnKeyEndLength);
        receiver.addPathBytes(TrieBackedRow.cellPathKey(cell.column(), cell.path(), BYTE_COMPARABLE_VERSION));
        return issueCell(cell, Stage.GET_COMPLEX_CELL);
    }

    private int issueCell(Cell<?> cell, Stage moveToStage)
    {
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
        if (activeRowLevelDeletion != partitionDeletion)
            assert activeRowLevelDeletion.equals(marker.closeDeletionTime(false)) : "Mismatched range markers. Expected " + activeRowLevelDeletion + " got " + marker.closeDeletionTime(false);

        TrieTombstoneMarker.Covering prevRange = activeRowLevelDeletion;
        activeRowLevelDeletion = marker.isOpen(false) ? TrieTombstoneMarker.covering(marker.openDeletionTime(false), TrieTombstoneMarker.Kind.RANGE)
                                                      : partitionDeletion;
        return issueBoundary(prevRange, activeRowLevelDeletion, null, 0, Stage.GET_UNFILTERED);
    }
}
