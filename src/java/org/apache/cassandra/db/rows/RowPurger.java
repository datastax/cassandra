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

import com.google.common.collect.Iterables;

import org.apache.cassandra.db.DeletionPurger;
import org.apache.cassandra.net.DseCompat;

/**
 * The rule that decides whether a row of a table has live data, and whether a purge drops a row.
 */
public interface RowPurger
{
    /**
     * A row has live data when its primary key liveness or any of its cells is live.
     */
    RowPurger PURGE_EMPTY_ROWS = (row, nowInSec) -> row.primaryKeyLivenessInfo().isLive(nowInSec)
                                                    || Iterables.any(row.cells(), cell -> cell.isLive(nowInSec));

    /**
     * A row has live data only when its primary key liveness is live (see {@link Row#purge} for its purge): the rule of
     * a view with a regular base column in its primary key (CASSANDRA-11500).
     */
    RowPurger PURGE_ROWS_WITH_EMPTY_PRIMARY_KEY = (row, nowInSec) -> row.primaryKeyLivenessInfo().isLive(nowInSec);

    /**
     * The rule of a view in DSE's format with {@code requiredColumns} columns required for the liveness of its rows: a
     * row has live data when it has a live cell of each of them, whatever its primary key liveness and deletion. A
     * purge that changes a row drops it when fewer of them have data left, its deletions included as DSE does in the
     * DSE modes, and outside them only when no deletion is left to keep.
     */
    static RowPurger requiredColumns(int requiredColumns)
    {
        return new PurgeRowsWithoutRequiredColumns(requiredColumns);
    }

    boolean hasLiveData(Row row, long nowInSec);

    /**
     * Whether a purge by {@code purger}, at {@code nowInSec}, drops a row whatever its deletions.
     */
    default boolean shouldPurgeRow(DeletionPurger purger, Row row, long nowInSec)
    {
        return false;
    }

    /**
     * What a purge that changed {@code row} into {@code purged} returns: null to drop it, or the row it keeps.
     */
    default Row purgeChangedRow(Row row, Row purged)
    {
        return purged;
    }

    final class PurgeRowsWithoutRequiredColumns implements RowPurger
    {
        private final int requiredColumns;

        private PurgeRowsWithoutRequiredColumns(int requiredColumns)
        {
            assert requiredColumns > 0;
            this.requiredColumns = requiredColumns;
        }

        private static boolean keepsDeletions()
        {
            return !DseCompat.writesForDse();
        }

        @Override
        public boolean hasLiveData(Row row, long nowInSec)
        {
            int live = 0;
            for (Cell<?> cell : row.cells())
            {
                if (cell.column().isRequiredForLiveness())
                {
                    if (!cell.isLive(nowInSec))
                        return false;
                    live++;
                }
            }
            return live == requiredColumns;
        }

        // outside the DSE modes, PURGE_ALL, which reads use on complete rows, drops a row without live data: a row a
        // read repair wrote without its required cells isn't read as live once the rest of its row is gone
        @Override
        public boolean shouldPurgeRow(DeletionPurger purger, Row row, long nowInSec)
        {
            return purger == DeletionPurger.PURGE_ALL && keepsDeletions() && !hasLiveData(row, nowInSec);
        }

        @Override
        public Row purgeChangedRow(Row row, Row purged)
        {
            int required = requiredColumnData(purged);
            if (required >= requiredColumns)
                return purged;
            // a trie-backed row is purged into a new row even when nothing changes
            if (!keepsDeletions())
                return purged.equals(row) ? row : null;
            if (required == requiredColumnData(row))
                return purged;
            // the required tombstones this purge removed stay as long as the other deletions the row is kept for
            return hasDeletions(purged) ? row : null;
        }

        private static boolean hasDeletions(Row row)
        {
            return !row.deletion().isLive()
                   || row.hasComplexDeletion()
                   || Iterables.any(row.cells(), Cell::isTombstone);
        }

        private static int requiredColumnData(Row row)
        {
            int required = 0;
            for (ColumnData data : row)
            {
                if (data.column().isRequiredForLiveness())
                    required++;
            }
            return required;
        }
    }
}
