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

import javax.annotation.Nullable;

import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.memtable.TrieCellData;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Cells;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.TrieTombstoneMarker.Covering;
import org.apache.cassandra.db.tries.BasicDeletionAwareTrie;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;

import static org.apache.cassandra.db.memtable.TrieMemtable.PartitionData;

/// The function we provide to the trie utilities to perform any partition and row inserts and updates.
/// This version is used when no secondary index is applied, which makes the process quite a bit simpler.
public class TriePartitionUpdater
{
    private final TrieMemtable.MemtableShard owner;
    protected final InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker>.Mutator<Object, TrieTombstoneMarker> mutator;

    public long dataSize;
    public long colUpdateTimeDelta;
    public int partitionsAdded;

    /// Holds a reference to the current partition's statistics, used to update them when merging data.
    protected PartitionData currentPartition;

    public TriePartitionUpdater(TrieMemtable.MemtableShard owner,
                                InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> data)
    {
        this.owner = owner;
        this.mutator = data.mutator(this::mergeData,
                                    this::mergeMarkers,
                                    true,
                                    TrieMemtable.FORCE_COPY_PARTITION_BOUNDARY,
                                    x -> { throw new AssertionError("Force copy should already be in effect for all range tries"); },
                                    this::dropLevelMarker);
    }

    /// Merge the given update into the data trie.
    public void mergeUpdate(BasicDeletionAwareTrie<Object, TrieTombstoneMarker> update) throws TrieSpaceExhaustedException
    {
        this.currentPartition = null;
        this.partitionsAdded = 0;
        this.dataSize = 0;
        this.colUpdateTimeDelta = Long.MAX_VALUE;

        try
        {
            mutator.apply(update);
        }
        finally
        {
            this.currentPartition = null; // clear the reference to avoid holding on to data
        }
    }

    /// Merge incoming live data (cell, liveness info or various level markers) with existing content.
    Object mergeData(@Nullable Object existing, @Nullable TrieTombstoneMarker existingDeletion, @Nullable Object update, @Nullable TrieTombstoneMarker incomingDeletion)
    {
        // Most common case first
        if (update instanceof CellData || update == null && existing instanceof CellData)
            return applyCell((TrieCellData) existing, applicable(existingDeletion), (CellData<?, ?>) update, applicable(incomingDeletion));
        else if (update == TrieBackedRow.COMPLEX_COLUMN_MARKER || update == null && existing == TrieBackedRow.COMPLEX_COLUMN_MARKER)
            return TrieBackedRow.COMPLEX_COLUMN_MARKER;
        else if (update instanceof LivenessInfo || update == null && existing instanceof LivenessInfo)
            return applyIncomingRowMarker((LivenessInfo) existing, applicable(existingDeletion), (LivenessInfo) update, incomingDeletion);
        else if (update == TrieBackedPartition.PARTITION_MARKER)
            return mergePartitionMarkers((PartitionData) existing, applicable(incomingDeletion));
        else
            throw new AssertionError("Unexpected update type: " + (update != null ? update.getClass() : "E" + existing.getClass()));
    }

    /// The size of a row's primary key liveness as counted in the memtable's data size. [LivenessInfo#EMPTY] is not
    /// counted: it carries no data, and it is also what remains of a row's liveness after the row is deleted, or what
    /// is dropped when a row has no cells, so counting it would make the total depend on the order of the writes.
    static long dataSizeOfLiveness(LivenessInfo liveness)
    {
        return liveness.isEmpty() ? 0 : liveness.dataSize();
    }

    static long dataSizeOfMarker(TrieTombstoneMarker marker)
    {
        if (!marker.isBoundary())
            return 0;
        // We will only count one of the sides.
        TrieTombstoneMarker.Covering rightSide = marker.rightDeletion();
        if (rightSide == null)
            return 0;
        else
            return rightSide.dataSize();
    }

    /// Sums the data size of the content and deletion markers of a trie the way this updater counts them in the
    /// memtable's live data size.
    public static class DataSizeWalker implements DeletionAwareTrie.ValueConsumer<Object, TrieTombstoneMarker>
    {
        private long dataSize = 0;

        public long dataSize()
        {
            return dataSize;
        }

        @Override
        public void content(Object content)
        {
            if (content instanceof CellData)
                dataSize += ((CellData<?, ?>) content).dataSizeWithoutPath();
            else if (content instanceof LivenessInfo)
                dataSize += dataSizeOfLiveness((LivenessInfo) content);
        }

        @Override
        public void deletionMarker(TrieTombstoneMarker marker)
        {
            dataSize += dataSizeOfMarker(marker);
        }
    }

    /// Merge an incoming tombstone with existing deletions.
    /// This will be called for all boundary tombstones in the update, but also for all existing boundaries that are
    /// covered by an incoming range.
    TrieTombstoneMarker mergeMarkers(@Nullable TrieTombstoneMarker existing, TrieTombstoneMarker update, boolean onReturnPath)
    {
        if (existing == null)
        {
            // We are adding a new tombstone. We are counting tombstones on the row level, so ones that introduce
            // or close column deletions should not count.
            // We will only count one of the sides as we want to increase the count by one for each pair.
            if (TriePartitionUpdate.startsRowDeletion(update))
                currentPartition.markAddedTombstones(1);

            dataSize += dataSizeOfMarker(update);
            return update;
        }
        else
        {
            TrieTombstoneMarker merged = update.mergeWith(existing);
            int hadTombstone = TriePartitionUpdate.startsRowDeletion(existing) ? 1 : 0;
            int hasTombstone = merged != null && TriePartitionUpdate.startsRowDeletion(merged) ? 1 : 0;
            currentPartition.markAddedTombstones(hasTombstone - hadTombstone);
            dataSize -= dataSizeOfMarker(existing);
            dataSize += dataSizeOfMarker(merged);
            return merged;
        }
    }

    private void dropLevelMarker(Object o)
    {
        if (o == LivenessInfo.EMPTY)
            currentPartition.markInsertedRows(-1);
        if (o instanceof TrieTombstoneMarker && ((TrieTombstoneMarker) o).rightDeletion() != null)
        {
            // Dropping ineffective row level markers does not change tombstoneCount.
            dataSize -= dataSizeOfMarker((TrieTombstoneMarker) o);
        }
    }

    LivenessInfo applyIncomingRowMarker(@Nullable LivenessInfo existing, Covering existingDeletion, LivenessInfo insert, TrieTombstoneMarker incomingDeletion)
    {
        insert = maybeDeleted(insert, existingDeletion);
        if (existing == null)
        {
            if (insert != null)
            {
                this.dataSize += dataSizeOfLiveness(insert);
                currentPartition.markInsertedRows(1);
            }
            return insert;
        }
        else
        {
            LivenessInfo reconciled = LivenessInfo.merge(maybeDeleted(existing, applicable(incomingDeletion)),
                                                         insert);
            if (reconciled != existing)
                this.dataSize += dataSizeOfLiveness(reconciled) - dataSizeOfLiveness(existing);

            return reconciled;
        }
    }

    private static LivenessInfo maybeDeleted(LivenessInfo liveness, Covering deletion)
    {
        if (liveness == null || liveness.isEmpty())
            return LivenessInfo.EMPTY;
        if (deletion == null)
            return liveness;
        return !deletion.deletes(liveness) ? liveness : LivenessInfo.EMPTY;
    }

    CellData<?, ?> applyCell(@Nullable TrieCellData existing, Covering existingDeletion, CellData<?, ?> update, Covering updatedDeletion)
    {
        update = maybeDeleted(update, existingDeletion);
        if (existing == null)
        {
            if (update != null)
                this.dataSize += update.dataSizeWithoutPath();
            return update;
        }
        else
        {
            CellData<?, ?> reconciled = Cells.<CellData>reconcile(maybeDeleted(existing, updatedDeletion),
                                                                  update);
            if (reconciled != existing)
            {
                if (reconciled != null)
                {
                    long timeDelta = Math.abs(reconciled.timestamp() - existing.timestamp());
                    if (timeDelta < colUpdateTimeDelta)
                        colUpdateTimeDelta = timeDelta;
                    this.dataSize += reconciled.dataSizeWithoutPath() - existing.dataSizeWithoutPath();
                }
                else
                {
                    this.dataSize -= existing.dataSizeWithoutPath();
                }
            }
            return reconciled;
        }
    }

    private static CellData<?, ?> maybeDeleted(CellData<?, ?> cell, Covering deletion)
    {
        if (deletion == null || cell == null)
            return cell;
        return !deletion.deletes(cell) ? cell : null;
    }

    /// Called at the partition boundary to merge the existing and new metadata associated with the partition. This needs
    /// to make sure that the statistics we track for the partition (dataSize) are updated for the changes caused by
    /// merging the update's rows.
    ///
    /// @param existing Any partition data already associated with the partition.
    /// @param incomingDeletion Any new deletion that applies to the partition.
    /// @return the combined partition data, creating a new marker if one did not already exist.
    protected PartitionData mergePartitionMarkers(@Nullable PartitionData existing, Covering incomingDeletion)
    {
        if (existing == null)
        {
            PartitionData newRef = new PartitionData(owner);
            ++this.partitionsAdded;
            return currentPartition = newRef;
        }

        assert owner == existing.owner;
        return currentPartition = existing;
    }

    static Covering applicable(TrieTombstoneMarker marker)
    {
        return marker != null ? marker.applicableToPointForward() : null;
    }
}
