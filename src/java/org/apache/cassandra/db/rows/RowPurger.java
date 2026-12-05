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

    boolean hasLiveData(Row row, long nowInSec);
}
