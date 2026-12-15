/*
 * Copyright DataStax, Inc.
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

package org.apache.cassandra.index.sai.plan;

import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Throwables;

/**
 * Counts the final number of partitions and rows returned by a query to the coordinator, after post-filtering and sorting.
 * Tombstones are not counted because they are not returned to the coordinator.
 */
class CountReturnedTransformation extends Transformation<UnfilteredRowIterator>
{
    private final QueryContext queryContext;
    private final Transformation<UnfilteredRowIterator> rowCounter;

    private CountReturnedTransformation(QueryContext queryContext)
    {
        this.queryContext = queryContext;
        rowCounter = new Transformation<>() {

            @Override
            protected Row applyToRow(Row row)
            {
                queryContext.checkpoint();
                queryContext.addRowsReturned(1);
                queryContext.addCellsReturned(row.cellsCount());
                return row;
            }

            @Override
            protected Row applyToStatic(Row row)
            {
                queryContext.addCellsReturned(row.cellsCount());
                return row;
            }
        };
    }

    /**
     * Updates the query context metrics about the number of partitions and rows returned to the coordinator
     * with the contents of the provided partition iterator.
     *
     * @param partition the partition iterator containing the final results to return to the coordinator
     * @param queryContext the query context to update with the metrics
     * @param onClose a callback to run after the provided partition iterator is closed, even if closing it fails
     * @return a copy of the provided partition iterator, which will populate the query context as it is consumed
     */
    static UnfilteredPartitionIterator apply(UnfilteredPartitionIterator partition, QueryContext queryContext, Runnable onClose)
    {
        // A transformation's onClose runs before its source closes, so the callback, which releases the query's
        // indexes, runs from the source's close instead, after the iterators reading those indexes have closed.
        return Transformation.apply(new RunAfterClose(partition, onClose), new CountReturnedTransformation(queryContext));
    }

    @Override
    protected UnfilteredRowIterator applyToPartition(UnfilteredRowIterator partition)
    {
        queryContext.checkpoint();
        queryContext.addPartitionsReturned(1);
        return Transformation.apply(partition, rowCounter);
    }

    private static class RunAfterClose extends AbstractUnfilteredPartitionIterator
    {
        private final UnfilteredPartitionIterator source;
        private final Runnable afterClose;

        private RunAfterClose(UnfilteredPartitionIterator source, Runnable afterClose)
        {
            this.source = source;
            this.afterClose = afterClose;
        }

        @Override
        public TableMetadata metadata()
        {
            return source.metadata();
        }

        @Override
        public boolean hasNext()
        {
            return source.hasNext();
        }

        @Override
        public UnfilteredRowIterator next()
        {
            return source.next();
        }

        @Override
        public void close()
        {
            Throwables.maybeFail(Throwables.perform(Throwables.close(null, source), afterClose::run));
        }
    }
}
