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
package org.apache.cassandra.db.filter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.apache.cassandra.db.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.db.aggregation.GroupMaker;
import org.apache.cassandra.db.aggregation.GroupingState;
import org.apache.cassandra.db.partitions.CachedPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BaseRowIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.BasePartitions;
import org.apache.cassandra.db.transform.BaseRows;
import org.apache.cassandra.db.transform.StoppingTransformation;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DseRefusedMessageException;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Object in charge of tracking if we have fetched enough data for a given query.
 * <p>
 * This is more complicated than a single count because we support {@code PER PARTITION}
 * limits, but also due to {@code GROUP BY} and paging.
 * </p>
 * <p>
 * Tracking happens by row count ({@see count()}) and bytes ({@see bytes()}), with the first exhausted limit
 * taking precedence.
 * </p>
 * <p>
 * When paging is used (see {@code forPaging} methods), the minimum number between the page size and the rows/bytes
 * limit is enforced, meaning that we'll never return more rows than requested.
 * </p>
 */
public abstract class DataLimits
{
    private static final Logger logger = LoggerFactory.getLogger(DataLimits.class);
    public static final Serializer serializer = new Serializer();

    public static final int NO_LIMIT = Integer.MAX_VALUE;

    public static final DataLimits NONE = new CQLLimits(NO_LIMIT, NO_LIMIT, NO_LIMIT, false)
    {
        @Override
        public boolean hasEnoughLiveData(CachedPartition cached, long nowInSec, boolean countPartitionsWithOnlyStaticData, boolean enforceStrictLiveness)
        {
            return false;
        }

        @Override
        public UnfilteredPartitionIterator filter(UnfilteredPartitionIterator iter,
                                                  long nowInSec,
                                                  boolean countPartitionsWithOnlyStaticData)
        {
            return iter;
        }

        @Override
        public UnfilteredRowIterator filter(UnfilteredRowIterator iter,
                                            long nowInSec,
                                            boolean countPartitionsWithOnlyStaticData)
        {
            return iter;
        }

        @Override
        public PartitionIterator filter(PartitionIterator iter, long nowInSec, boolean countPartitionsWithOnlyStaticData, boolean enforceStrictLiveness)
        {
            return iter;
        }
    };

    // We currently deal with distinct queries by querying full partitions but limiting the result at 1 row per
    // partition (see SelectStatement.makeFilter). So an "unbounded" distinct is still actually doing some filtering.
    public static final DataLimits DISTINCT_NONE = new CQLLimits(NO_LIMIT, NO_LIMIT, 1, true);

    public enum Kind
    {
        CQL_LIMIT(0),
        CQL_PAGING_LIMIT(1),
        /** @deprecated See CASSANDRA-16582 */
        @Deprecated(since = "4.0") THRIFT_LIMIT(), //Deprecated and unused in 4.0, stop publishing in 5.0, reclaim in 6.0
        /** @deprecated See CASSANDRA-16582 */
        @Deprecated(since = "4.0") SUPER_COLUMN_COUNTING_LIMIT(), //Deprecated and unused in 4.0, stop publishing in 5.0, reclaim in 6.0
        CQL_GROUP_BY_LIMIT(2),
        CQL_GROUP_BY_PAGING_LIMIT(3);

        /**
         * DSE compatibility ordinal for Kind values unknown to DSE.
         */
        private static final int UNDEFINED = -1;
        /**
         * DSE compatibility values for Kind values. Some of the ordinals may be undefined, in which case the value is null.
         */
        private static final Kind[] DSE_COMPATIBILITY_VALUES;

        static
        {
            Kind[] values = values();
            DSE_COMPATIBILITY_VALUES = new Kind[values.length];
            for (Kind kind : values)
            {
                if (kind.dseCompatibilityOrdinal != UNDEFINED)
                {
                    assert DSE_COMPATIBILITY_VALUES[kind.dseCompatibilityOrdinal] == null : "Duplicate DSE compatibility ordinal " + kind.dseCompatibilityOrdinal;
                    DSE_COMPATIBILITY_VALUES[kind.dseCompatibilityOrdinal] = kind;
                }
            }
        }

        /**
         * The ordinal DSE uses for this kind, written and read at
         * {@link org.apache.cassandra.net.MessagingService.Version#VERSION_30} (the older DSE &lt;-&gt; CC migration dialect)
         * and, in DSE 6 compatibility mode, at {@link org.apache.cassandra.net.MessagingService.Version#VERSION_3014}
         * (DSE writes its own ordinals there too). The DSE 5.1 compatibility mode writes and reads the ordinals of the
         * enum at both, as Apache Cassandra 3.11 and DSE 5.1 do. DSE doesn't know {@link #THRIFT_LIMIT} and
         * {@link #SUPER_COLUMN_COUNTING_LIMIT}, so the compatibility ordinals of the GROUP BY kinds are shifted by 2.
         */
        private final int dseCompatibilityOrdinal;

        Kind(int dseCompatibilityOrdinal)
        {
            this.dseCompatibilityOrdinal = dseCompatibilityOrdinal;
        }

        Kind()
        {
            this(UNDEFINED);
        }

        public int dseCompatibilityOrdinal()
        {
            assert dseCompatibilityOrdinal != UNDEFINED : "DSE compatibility ordinal not defined for kind " + this;
            return dseCompatibilityOrdinal;
        }
    }

    public static DataLimits cqlLimits(int cqlRowLimit)
    {
        return cqlRowLimit == NO_LIMIT ? NONE : new CQLLimits(NO_LIMIT, cqlRowLimit, NO_LIMIT, false);
    }

    public static DataLimits cqlLimits(int cqlRowLimit, int perPartitionLimit)
    {
        return cqlRowLimit == NO_LIMIT && perPartitionLimit == NO_LIMIT
             ? NONE
             : new CQLLimits(NO_LIMIT, cqlRowLimit, perPartitionLimit, false);
    }

    private static DataLimits cqlLimits(int bytesLimit, int cqlRowLimit, int perPartitionLimit, boolean isDistinct)
    {
        return bytesLimit == NO_LIMIT && cqlRowLimit == NO_LIMIT && perPartitionLimit == NO_LIMIT && !isDistinct
             ? NONE
             : new CQLLimits(bytesLimit, cqlRowLimit, perPartitionLimit, isDistinct);
    }

    public static DataLimits groupByLimits(int groupLimit,
                                           int groupPerPartitionLimit,
                                           int bytesLimit,
                                           int rowLimit,
                                           AggregationSpecification groupBySpec)
    {
        return new CQLGroupByLimits(groupLimit, groupPerPartitionLimit, bytesLimit, rowLimit, groupBySpec);
    }

    public static DataLimits distinctLimits(int cqlRowLimit)
    {
        return CQLLimits.distinct(cqlRowLimit);
    }

    public abstract Kind kind();

    public abstract boolean isUnlimited();
    public abstract boolean isDistinct();

    public boolean isGroupByLimit()
    {
        return false;
    }

    /** The aggregation of a GROUP BY limit, or null for any other limit. */
    public AggregationSpecification groupBySpecification()
    {
        return null;
    }

    /**
     * Returns true if the count limit is not reached.
     *
     * Note: currently this method's only usage is for paging, where it is checked after processing a page as a quick
     * signal that the data for the query is complete - if the count limit is not reached at the end of the page, this
     * must be because there is no more data to return.
     */
    public boolean isCounterBelowLimits(Counter counter)
    {
        return counter.counted() < count() && counter.bytesCounted() < bytes();
    }

    /**
     * Returns whether the replica response counted by the given counter, which is still open, stopped before reaching
     * these limits, which means that the replica has no more data to return.
     * <p>
     * This is {@link #isCounterBelowLimits(Counter)} for everything but GROUP BY limits. A GROUP BY counter only counts
     * a group once the next one starts, or when it is closed, while a replica stops as soon as it has returned as many
     * groups as the limit. So a counter over the response of a replica that returned exactly that many groups has
     * counted one group less, unless the group that is still open is taken into account.
     */
    public boolean isReplicaExhausted(Counter counter)
    {
        return isCounterBelowLimits(counter);
    }

    /**
     * Returns whether the merged result counted by {@code mergedCounter} needs no more rows from a replica whose last
     * row so far is the row at {@code lastClustering} of {@code partitionKey}.
     * <p>
     * Only GROUP BY limits can tell, as their counters only count a group once the next one starts, and don't stop at
     * the row or byte limit when they only count, or count manually. The merged result needs no more
     * rows from the replica when it has as many rows or bytes as the row or byte limit, or as many groups as the limit
     * with its open group and the open group has all the rows of the replica: when the replica's last row is in a later
     * group, or is the last row of the open group and the replica stopped at the end of a group or of its data, which
     * the counter of the replica's response to the command tells, if the replica returned nothing else. When the open
     * group is the last group of the previous page, of which the merged result has no row, it has all the rows of a
     * replica whose response to the command has no row: the next row of that replica starts a new group.
     *
     * @param mergedCounter the counter of the merged result, which counts the rows of the responses of all the replicas
     * @param replicaCounter the counter of the replica's response to the command, if the replica returned nothing
     * else, or {@code null}
     * @param partitionKey the partition of the replica's last row, or {@code null} if the replica returned no row
     * @param lastClustering the clustering of the replica's last row, or {@code null} if the replica returned no row
     */
    public boolean isCompleteWithLastRowOf(Counter mergedCounter,
                                           @Nullable Counter replicaCounter,
                                           @Nullable DecoratedKey partitionKey,
                                           @Nullable Clustering<?> lastClustering,
                                           ClusteringComparator comparator,
                                           boolean reversed)
    {
        return false;
    }

    public abstract DataLimits forPaging(PageSize pageSize);
    public abstract DataLimits forPaging(PageSize pageSize, ByteBuffer lastReturnedKey, int lastReturnedKeyRemaining);

    public abstract DataLimits forShortReadRetry(int toFetch);

    /**
     * Creates a <code>DataLimits</code> instance to be used for paginating internally GROUP BY queries.
     *
     * @param state the <code>GroupMaker</code> state
     * @return a <code>DataLimits</code> instance to be used for paginating internally GROUP BY queries
     */
    public DataLimits forGroupByInternalPaging(GroupingState state)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Whether this is for the continuation of a paged query, that is, whether it comes from
     * {@link #forPaging(PageSize, ByteBuffer, int)} or {@link #forGroupByInternalPaging}.
     *
     * @return whether this is for the continuation of a paged query
     */
    public boolean isPagingContinuation()
    {
        return false;
    }

    public abstract boolean hasEnoughLiveData(CachedPartition cached,
                                              long nowInSec,
                                              boolean countPartitionsWithOnlyStaticData,
                                              boolean enforceStrictLiveness);

    /**
     * Returns a new {@code Counter} for this limits.
     *
     * @param nowInSec the current time in second (to decide what is expired or not).
     * @param assumeLiveData if true, the counter will assume that every row passed is live and won't
     * thus check for liveness, otherwise it will. This should be {@code true} when used on a
     * {@code RowIterator} (since it only returns live rows), false otherwise.
     * @param countPartitionsWithOnlyStaticData if {@code true} the partitions with only static data should be counted
     * as 1 valid row.
     * @param enforceStrictLiveness whether the row should be purged if there is no PK liveness info,
     * normally retrieved from {@link org.apache.cassandra.schema.TableMetadata#enforceStrictLiveness()}
     * @return a new {@code Counter} for this limits.
     */
    public abstract Counter newCounter(long nowInSec,
                                       boolean assumeLiveData,
                                       boolean countPartitionsWithOnlyStaticData,
                                       boolean enforceStrictLiveness);

    /**
     * The max number of bytes this limits enforces.
     * <p>
     * Note that if this value is set, less rows might be returned if the size of the current rows exceeds the bytes limit.
     *
     * @return the maximum number of bytes this limits enforces.
     */
    public abstract int bytes();

    /**
     * The max number of rows this limits enforces. Note that this means traversed rows, regardless we use grouping or not.
     * <p>
     * @return the maximum number of rows this limits enforces.
     */
    @VisibleForTesting
    public abstract int rows();

    /**
     * The max number of results this limits enforces.
     * <p>
     * Note that the actual definition of "results" depends a bit: for "normal" queries it's a number of rows,
     * but for GROUP BY queries it's a number of groups.
     *
     * @return the maximum number of results this limits enforces.
     */
    public abstract int count();

    public abstract int perPartitionCount();

    /**
     * Returns equivalent limits but where any internal state kept to track where we are of paging and/or grouping is
     * discarded.
     */
    public abstract DataLimits withoutState();

    /**
     * Returns a copy of this DataLimits with updated counted limit whatever it is (either the rows limit
     * or groups limit depending on the actual implementation)
     */
    public abstract DataLimits withCountedLimit(int newCountedLimit);

    /**
     * Returns a copy of this DataLimits with updated bytes limit.
     */
    public abstract DataLimits withBytesLimit(int bytesLimit);

    public UnfilteredPartitionIterator filter(UnfilteredPartitionIterator iter,
                                              long nowInSec,
                                              boolean countPartitionsWithOnlyStaticData)
    {
        return this.newCounter(nowInSec,
                               false,
                               countPartitionsWithOnlyStaticData,
                               iter.metadata().enforceStrictLiveness())
                   .applyTo(iter);
    }

    public UnfilteredRowIterator filter(UnfilteredRowIterator iter,
                                        long nowInSec,
                                        boolean countPartitionsWithOnlyStaticData)
    {
        return this.newCounter(nowInSec,
                               false,
                               countPartitionsWithOnlyStaticData,
                               iter.metadata().enforceStrictLiveness())
                   .applyTo(iter);
    }

    public PartitionIterator filter(PartitionIterator iter, long nowInSec, boolean countPartitionsWithOnlyStaticData, boolean enforceStrictLiveness)
    {
        return this.newCounter(nowInSec, true, countPartitionsWithOnlyStaticData, enforceStrictLiveness).applyTo(iter);
    }

    /**
     * Estimate the number of results that a full scan of the provided cfs would yield.
     */
    public abstract float estimateTotalResults(ColumnFamilyStore cfs);

    public abstract String toCQLString();

    public static abstract class Counter extends StoppingTransformation<BaseRowIterator<?>>
    {
        protected final long nowInSec;
        protected final boolean assumeLiveData;
        private final boolean enforceStrictLiveness;

        // false means we do not propagate our stop signals onto the iterator, we only count
        protected boolean enforceLimits = true;

        // the partition started by countPartitionStart()
        private DecoratedKey countedPartitionKey;

        protected Counter(long nowInSec, boolean assumeLiveData, boolean enforceStrictLiveness)
        {
            this.nowInSec = nowInSec;
            this.assumeLiveData = assumeLiveData;
            this.enforceStrictLiveness = enforceStrictLiveness;
        }

        public Counter onlyCount()
        {
            this.enforceLimits = false;
            return this;
        }

        public PartitionIterator applyTo(PartitionIterator partitions)
        {
            return Transformation.apply(partitions, this);
        }

        public UnfilteredPartitionIterator applyTo(UnfilteredPartitionIterator partitions)
        {
            return Transformation.apply(partitions, this);
        }

        public UnfilteredRowIterator applyTo(UnfilteredRowIterator partition)
        {
            return (UnfilteredRowIterator) applyToPartition(partition);
        }

        public RowIterator applyTo(RowIterator partition)
        {
            return (RowIterator) applyToPartition(partition);
        }

        /**
         * Starts counting the rows of the given partition, closing the previous partition. This and
         * {@link #countRow(Row)} are a manual alternative to the {@code applyTo} methods, which count the partitions and
         * rows of an iterator as it is consumed. Partitions must come in order, each one once.
         */
        public void countPartitionStart(DecoratedKey partitionKey)
        {
            if (countedPartitionKey != null)
                onPartitionClose();
            countedPartitionKey = partitionKey;
            applyToPartition(partitionKey, Rows.EMPTY_STATIC_ROW);
        }

        /**
         * Counts the static row of the partition started by {@link #countPartitionStart(DecoratedKey)}, which has no rows
         * counted: a partition without rows counts for its static row when it is closed.
         */
        public void countStaticRow(Row staticRow)
        {
            applyToPartition(countedPartitionKey, staticRow);
        }

        /**
         * Counts a row of the partition started by {@link #countPartitionStart(DecoratedKey)}.
         */
        public void countRow(Row row)
        {
            applyToRow(row);
        }

        /**
         * The number of results counted.
         * <p>
         * Note that the definition of "results" should be the same that for {@link #count}.
         *
         * @return the number of results counted.
         */
        public abstract int counted();

        public abstract int countedInCurrentPartition();

        /**
         * The number of bytes for the counted rows.
         *
         * @return the number of bytes counted.
         */
        public abstract int bytesCounted();
        /**
         * The number of rows counted.
         *
         * @return the number of rows counted.
         */
        public abstract int rowsCounted();

        /**
         * The number of rows counted in the current partition.
         *
         * @return the number of rows counted in the current partition.
         */
        public abstract int rowsCountedInCurrentPartition();

        public abstract boolean isDone();
        public abstract boolean isDoneForPartition();

        protected boolean isLive(Row row)
        {
            return assumeLiveData || row.hasLiveData(nowInSec, enforceStrictLiveness);
        }

        @Override
        protected BaseRowIterator<?> applyToPartition(BaseRowIterator<?> partition)
        {
            return partition instanceof UnfilteredRowIterator ? Transformation.apply((UnfilteredRowIterator) partition, this)
                                                              : Transformation.apply((RowIterator) partition, this);
        }

        // called before we process a given partition
        protected abstract void applyToPartition(DecoratedKey partitionKey, Row staticRow);

        @Override
        protected void attachTo(BasePartitions partitions)
        {
            if (enforceLimits)
                super.attachTo(partitions);
            if (isDone())
                stop();
        }

        @Override
        protected void attachTo(BaseRows rows)
        {
            if (enforceLimits)
                super.attachTo(rows);
            applyToPartition(rows.partitionKey(), rows.staticRow());
            if (isDoneForPartition())
                stopInPartition();
        }

        @Override
        public void onClose()
        {
            super.onClose();
        }
    }

    /**
     * Limits used by CQL; this counts rows or bytes read. Please note:
     * <ul>
     * <li>When paging on rows, the minimum number of rows between the current limit and the page size is used as actual limit.</li>
     * <li>When paging on bytes, the number of bytes takes precedence over the rows limit.</li>
     * </ul>
     */
    private static class CQLLimits extends DataLimits
    {
        protected final int bytesLimit;
        protected final int rowLimit;
        protected final int perPartitionLimit;

        // Whether the query is a distinct query or not.
        protected final boolean isDistinct;

        private CQLLimits(int bytesLimit, int rowsLimit, int perPartitionLimit, boolean isDistinct)
        {
            this.bytesLimit = bytesLimit;
            this.rowLimit = rowsLimit;
            this.perPartitionLimit = perPartitionLimit;
            this.isDistinct = isDistinct;
        }

        private static CQLLimits distinct(int rowLimit)
        {
            return new CQLLimits(NO_LIMIT, rowLimit, 1, true);
        }

        public Kind kind()
        {
            return Kind.CQL_LIMIT;
        }

        public boolean isUnlimited()
        {
            return bytesLimit == NO_LIMIT && rowLimit == NO_LIMIT && perPartitionLimit == NO_LIMIT;
        }

        public boolean isDistinct()
        {
            return isDistinct;
        }

        public DataLimits forPaging(PageSize pageSize)
        {
            return new CQLLimits(pageSize.minBytesCount(bytesLimit),
                                 pageSize.minRowsCount(rowLimit),
                                 perPartitionLimit,
                                 isDistinct);
        }

        public DataLimits forPaging(PageSize pageSize, ByteBuffer lastReturnedKey, int lastReturnedKeyRemaining)
        {
            return new CQLPagingLimits(pageSize.minBytesCount(bytesLimit),
                                       pageSize.minRowsCount(rowLimit),
                                       perPartitionLimit,
                                       isDistinct,
                                       lastReturnedKey,
                                       lastReturnedKeyRemaining);
        }

        public DataLimits forShortReadRetry(int toFetch)
        {
            return new CQLLimits(bytesLimit, toFetch, perPartitionLimit, isDistinct);
        }

        public boolean hasEnoughLiveData(CachedPartition cached, long nowInSec, boolean countPartitionsWithOnlyStaticData, boolean enforceStrictLiveness)
        {
            // We want the number of row that are currently live. Getting that precise number forces
            // us to iterate the cached partition in general, but we can avoid that if:
            //   - The number of rows with at least one non-expiring cell is greater than what we ask,
            //     in which case we know we have enough live.
            //   - The number of rows is less than requested, in which case we  know we won't have enough.
            if (cached.rowsWithNonExpiringCells() >= rowLimit)
                return true;

            if (cached.rowCount() < rowLimit)
                return false;

            // Otherwise, we need to re-count

            DataLimits.Counter counter = newCounter(nowInSec, false, countPartitionsWithOnlyStaticData, enforceStrictLiveness);
            try (UnfilteredRowIterator cacheIter = cached.unfilteredIterator(ColumnFilter.selection(cached.columns()), Slices.ALL, false);
                 UnfilteredRowIterator iter = counter.applyTo(cacheIter))
            {
                // Consume the iterator until we've counted enough
                while (iter.hasNext())
                    iter.next();
                return counter.isDone();
            }
        }

        public Counter newCounter(long nowInSec,
                                  boolean assumeLiveData,
                                  boolean countPartitionsWithOnlyStaticData,
                                  boolean enforceStrictLiveness)
        {
            return new CQLCounter(nowInSec, assumeLiveData, countPartitionsWithOnlyStaticData, enforceStrictLiveness);
        }

        public int bytes()
        {
            return bytesLimit;
        }

        public int rows()
        {
            return rowLimit;
        }

        public int count()
        {
            return rowLimit;
        }

        public int perPartitionCount()
        {
            return perPartitionLimit;
        }

        public DataLimits withoutState()
        {
            return this;
        }

        @Override
        public DataLimits withCountedLimit(int newCountedLimit)
        {
            return new CQLLimits(bytesLimit, newCountedLimit, perPartitionLimit, isDistinct);
        }

        @Override
        public DataLimits withBytesLimit(int bytesLimit)
        {
            return new CQLLimits(bytesLimit, rowLimit, perPartitionLimit, isDistinct);
        }

        public float estimateTotalResults(ColumnFamilyStore cfs)
        {
            // TODO: we should start storing stats on the number of rows (instead of the number of cells, which
            // is what getMeanColumns returns)
            float rowsPerPartition = ((float) cfs.getMeanEstimatedCellPerPartitionCount()) / cfs.metadata().regularColumns().size();
            return rowsPerPartition * (cfs.estimateKeys());
        }

        protected class CQLCounter extends Counter
        {
            /**
             * Bytes and rows counted by this counter.
             */
            protected int bytesCounted;
            protected int rowsCounted;
            protected int rowsInCurrentPartition;
            protected final boolean countPartitionsWithOnlyStaticData;

            protected int staticRowBytes;

            protected boolean hasLiveStaticRow;

            public CQLCounter(long nowInSec,
                              boolean assumeLiveData,
                              boolean countPartitionsWithOnlyStaticData,
                              boolean enforceStrictLiveness)
            {
                super(nowInSec, assumeLiveData, enforceStrictLiveness);
                this.countPartitionsWithOnlyStaticData = countPartitionsWithOnlyStaticData;
            }

            @Override
            public void applyToPartition(DecoratedKey partitionKey, Row staticRow)
            {
                rowsInCurrentPartition = 0;
                hasLiveStaticRow = !staticRow.isEmpty() && isLive(staticRow);
                staticRowBytes = hasLiveStaticRow && bytesLimit != NO_LIMIT ? staticRow.liveDataSize(nowInSec) : 0;
            }

            @Override
            public Row applyToRow(Row row)
            {
                if (isLive(row))
                    incrementRowCount(bytesLimit != NO_LIMIT ? row.liveDataSize(nowInSec) : 0);
                return row;
            }

            @Override
            public void onPartitionClose()
            {
                // Normally, we don't count static rows as from a CQL point of view, it will be merge with other
                // rows in the partition. However, if we only have the static row, it will be returned as one row
                // so count it.
                if (countPartitionsWithOnlyStaticData && hasLiveStaticRow && rowsInCurrentPartition == 0)
                    incrementRowCount(staticRowBytes);
                super.onPartitionClose();
            }

            protected void incrementRowCount(int liveRowSize)
            {
                bytesCounted += liveRowSize;
                rowsCounted++;
                rowsInCurrentPartition++;
                if (bytesCounted >= bytesLimit || rowsCounted >= rowLimit)
                    stop();
                if (rowsInCurrentPartition >= perPartitionLimit)
                    stopInPartition();
            }

            public int counted()
            {
                return rowsCounted;
            }

            public int countedInCurrentPartition()
            {
                return rowsInCurrentPartition;
            }

            public int bytesCounted()
            {
                return bytesCounted;
            }

            public int rowsCounted()
            {
                return rowsCounted;
            }

            public int rowsCountedInCurrentPartition()
            {
                return rowsInCurrentPartition;
            }

            public boolean isDone()
            {
                return rowsCounted >= rowLimit || bytesCounted >= bytesLimit || counted() >= count();
            }

            public boolean isDoneForPartition()
            {
                return isDone() || rowsInCurrentPartition >= perPartitionLimit;
            }

            @Override
            public String toString()
            {
                return String.format("%s(bytes=%s/%s, rows=%s/%s, partition-rows=%s/%s)", this.getClass().getName(),
                                     bytesCounted(), bytesLimit, rowsCounted(), rowLimit, rowsCountedInCurrentPartition(), perPartitionLimit);
            }
        }

        @Override
        public String toString()
        {
            return toCQLString();
        }

        @Override
        public String toCQLString()
        {
            List<String> limits = new ArrayList<>(3);

            if (bytesLimit != NO_LIMIT)
                limits.add("BYTES LIMIT " + bytesLimit);
            if (rowLimit != NO_LIMIT)
                limits.add("LIMIT " + rowLimit);
            if (perPartitionLimit != NO_LIMIT)
                limits.add("PER PARTITION LIMIT " + perPartitionLimit);

            return String.join(" ", limits);
        }
    }

    private static class CQLPagingLimits extends CQLLimits
    {
        private final ByteBuffer lastReturnedKey;
        private final int lastReturnedKeyRemaining;

        public CQLPagingLimits(int bytesLimit, int rowLimit, int perPartitionLimit, boolean isDistinct, ByteBuffer lastReturnedKey, int lastReturnedKeyRemaining)
        {
            super(bytesLimit, rowLimit, perPartitionLimit, isDistinct);
            this.lastReturnedKey = lastReturnedKey;
            this.lastReturnedKeyRemaining = lastReturnedKeyRemaining;
        }

        @Override
        public Kind kind()
        {
            return Kind.CQL_PAGING_LIMIT;
        }

        @Override
        public DataLimits forPaging(PageSize pageSize)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public DataLimits forPaging(PageSize pageSize, ByteBuffer lastReturnedKey, int lastReturnedKeyRemaining)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isPagingContinuation()
        {
            return true;
        }

        @Override
        public DataLimits withoutState()
        {
            return new CQLLimits(bytesLimit, rowLimit, perPartitionLimit, isDistinct);
        }

        @Override
        public DataLimits withCountedLimit(int newCountedLimit)
        {
            return new CQLPagingLimits(bytesLimit, newCountedLimit, perPartitionLimit, isDistinct, lastReturnedKey, lastReturnedKeyRemaining);
        }

        @Override
        public DataLimits withBytesLimit(int bytesLimit)
        {
            return new CQLPagingLimits(bytesLimit, rowLimit, perPartitionLimit, isDistinct, lastReturnedKey, lastReturnedKeyRemaining);
        }

        @Override
        public Counter newCounter(long nowInSec, boolean assumeLiveData, boolean countPartitionsWithOnlyStaticData, boolean enforceStrictLiveness)
        {
            return new PagingAwareCounter(nowInSec, assumeLiveData, countPartitionsWithOnlyStaticData, enforceStrictLiveness);
        }

        private class PagingAwareCounter extends CQLCounter
        {
            private PagingAwareCounter(long nowInSec,
                                       boolean assumeLiveData,
                                       boolean countPartitionsWithOnlyStaticData,
                                       boolean enforceStrictLiveness)
            {
                super(nowInSec, assumeLiveData, countPartitionsWithOnlyStaticData, enforceStrictLiveness);
            }

            @Override
            public void applyToPartition(DecoratedKey partitionKey, Row staticRow)
            {
                if (partitionKey.getKey().equals(lastReturnedKey))
                {
                    rowsInCurrentPartition = perPartitionLimit - lastReturnedKeyRemaining;
                    // lastReturnedKey is the last key for which we're returned rows in the first page.
                    // So, since we know we have returned rows, we know we have accounted for the static row
                    // if any already, so force hasLiveStaticRow to false so we make sure to not count it
                    // once more.
                    hasLiveStaticRow = false;
                    staticRowBytes = 0;
                }
                else
                {
                    super.applyToPartition(partitionKey, staticRow);
                }
            }
        }

        @Override
        public String toString()
        {
            return new StringJoiner(", ", CQLPagingLimits.class.getSimpleName() + "[", "]")
                   .add("super=" + super.toString())
                   .add("lastReturnedKey=" + (lastReturnedKey != null ? ByteBufferUtil.bytesToHex(lastReturnedKey) : null))
                   .add("lastReturnedKeyRemaining=" + lastReturnedKeyRemaining)
                   .toString();
        }
    }

    /**
     * <code>CQLLimits</code> used for GROUP BY queries or queries with aggregates.
     * <p>Internally, GROUP BY queries are always paginated by number of rows to avoid OOMExceptions. By consequence,
     * the limits keep track of the number of rows as well as the number of groups.</p>
     * <p>A group can only be counted if the next group or the end of the data is reached.</p>
     */
    private static class CQLGroupByLimits extends CQLLimits
    {
        /**
         * The <code>GroupMaker</code> state
         */
        protected final GroupingState state;

        /**
         * The GROUP BY specification
         */
        protected final AggregationSpecification groupBySpec;

        /**
         * The limit on the number of groups
         */
        protected final int groupLimit;

        /**
         * The limit on the number of groups per partition
         */
        protected final int groupPerPartitionLimit;

        public CQLGroupByLimits(int groupLimit,
                                int groupPerPartitionLimit,
                                int bytesLimit,
                                int rowLimit,
                                AggregationSpecification groupBySpec)
        {
            this(groupLimit, groupPerPartitionLimit, bytesLimit, rowLimit, groupBySpec, GroupingState.EMPTY_STATE);
        }

        private CQLGroupByLimits(int groupLimit,
                                 int groupPerPartitionLimit,
                                 int bytesLimit,
                                 int rowLimit,
                                 AggregationSpecification groupBySpec,
                                 GroupingState state)
        {
            super(bytesLimit, rowLimit, NO_LIMIT, false);
            this.groupLimit = groupLimit;
            this.groupPerPartitionLimit = groupPerPartitionLimit;
            this.groupBySpec = groupBySpec;
            this.state = state;
        }

        @Override
        public Kind kind()
        {
            return Kind.CQL_GROUP_BY_LIMIT;
        }

        @Override
        public boolean isGroupByLimit()
        {
            return true;
        }

        @Override
        public AggregationSpecification groupBySpecification()
        {
            return groupBySpec;
        }

        public boolean isUnlimited()
        {
            return groupLimit == NO_LIMIT && groupPerPartitionLimit == NO_LIMIT && super.isUnlimited();
        }

        public DataLimits forShortReadRetry(int toFetch)
        {
            return new CQLLimits(NO_LIMIT, toFetch, NO_LIMIT, false);
        }

        @Override
        public float estimateTotalResults(ColumnFamilyStore cfs)
        {
            // For the moment, we return the estimated number of rows as we have no good way of estimating
            // the number of groups that will be returned. Hopefully, we should be able to fix
            // that problem at some point.
            return super.estimateTotalResults(cfs);
        }

        @Override
        public DataLimits forPaging(PageSize pageSize)
        {
            if (logger.isTraceEnabled())
                logger.trace("{} forPaging({})", hashCode(), pageSize);

            return new CQLGroupByLimits(groupLimit,
                                        groupPerPartitionLimit,
                                        pageSize.minBytesCount(bytesLimit),
                                        pageSize.minRowsCount(rowLimit),
                                        groupBySpec,
                                        state);
        }

        @Override
        public DataLimits forPaging(PageSize pageSize, ByteBuffer lastReturnedKey, int lastReturnedKeyRemaining)
        {
            if (logger.isTraceEnabled())
                logger.trace("{} forPaging({}, {}, {}) vs state {}/{}",
                             hashCode(),
                             pageSize,
                             lastReturnedKey == null ? "null" : ByteBufferUtil.bytesToHex(lastReturnedKey),
                             lastReturnedKeyRemaining,
                             state.partitionKey() == null ? "null" : ByteBufferUtil.bytesToHex(state.partitionKey()),
                             state.clustering() == null ? "null" : state.clustering().toString());

            return new CQLGroupByPagingLimits(groupLimit,
                                              groupPerPartitionLimit,
                                              pageSize.minBytesCount(bytesLimit),
                                              pageSize.minRowsCount(rowLimit),
                                              groupBySpec,
                                              state,
                                              lastReturnedKey,
                                              lastReturnedKeyRemaining);
        }

        @Override
        public DataLimits forGroupByInternalPaging(GroupingState state)
        {
            return new CQLGroupByLimits(groupLimit,
                                        groupPerPartitionLimit,
                                        bytesLimit,
                                        rowLimit,
                                        groupBySpec,
                                        state);
        }

        @Override
        public Counter newCounter(long nowInSec,
                                  boolean assumeLiveData,
                                  boolean countPartitionsWithOnlyStaticData,
                                  boolean enforceStrictLiveness)
        {
            return new GroupByAwareCounter(nowInSec, assumeLiveData, countPartitionsWithOnlyStaticData, enforceStrictLiveness);
        }

        @Override
        public int count()
        {
            return groupLimit;
        }

        @Override
        public int perPartitionCount()
        {
            return groupPerPartitionLimit;
        }

        @Override
        public DataLimits withoutState()
        {
            return state == GroupingState.EMPTY_STATE
                 ? this
                 : new CQLGroupByLimits(groupLimit, groupPerPartitionLimit, bytesLimit, rowLimit, groupBySpec);
        }

        @Override
        public DataLimits withCountedLimit(int newCountedLimit)
        {
            return new CQLGroupByLimits(newCountedLimit, groupPerPartitionLimit, bytesLimit, rowLimit, groupBySpec, state);
        }

        @Override
        public DataLimits withBytesLimit(int bytesLimit)
        {
            return new CQLGroupByLimits(groupLimit, groupPerPartitionLimit, bytesLimit, rowLimit, groupBySpec, state);
        }



        @Override
        public String toString()
        {
            List<String> limits = new ArrayList<>(4);

            if (groupLimit != NO_LIMIT)
                limits.add("GROUP LIMIT " + groupLimit);
            if (groupPerPartitionLimit != NO_LIMIT)
                limits.add("GROUP PER PARTITION LIMIT " + groupPerPartitionLimit);
            if (bytesLimit != NO_LIMIT)
                limits.add("BYTES LIMIT " + bytesLimit);
            if (rowLimit != NO_LIMIT)
                limits.add("ROWS LIMIT " + rowLimit);

            return String.join(" ", limits);
        }

        @Override
        public boolean isCounterBelowLimits(Counter counter)
        {
            return counter.rowsCounted() < rowLimit && counter.bytesCounted() < bytesLimit && counter.counted() < groupLimit;
        }

        @Override
        public boolean isReplicaExhausted(Counter counter)
        {
            GroupByAwareCounter groupByCounter = (GroupByAwareCounter) counter;
            int groups = groupByCounter.groupCounted + (groupByCounter.hasUnfinishedGroup ? 1 : 0);
            return groupByCounter.rowsCounted < rowLimit && groupByCounter.bytesCounted < bytesLimit && groups < groupLimit;
        }

        @Override
        public boolean isCompleteWithLastRowOf(Counter mergedCounter,
                                               @Nullable Counter replicaCounter,
                                               @Nullable DecoratedKey partitionKey,
                                               @Nullable Clustering<?> lastClustering,
                                               ClusteringComparator comparator,
                                               boolean reversed)
        {
            GroupByAwareCounter merged = (GroupByAwareCounter) mergedCounter;
            GroupByAwareCounter replica = (GroupByAwareCounter) replicaCounter;

            // the merged result has as many rows, or bytes, as the row or byte limit
            if (merged.rowsCounted >= rowLimit || merged.bytesCounted >= bytesLimit)
                return true;

            if (groupPerPartitionLimit != NO_LIMIT
                || !merged.hasUnfinishedGroup
                || merged.groupCounted + 1 < groupLimit)
                return false;

            // the open group is the last group of the previous page (see GroupingState)
            if (merged.lastRowPartitionKey == null)
                return replica != null && replica.rowsCounted == 0;

            if (partitionKey == null || lastClustering == null)
                return false;

            int cmp = partitionKey.compareTo(merged.lastRowPartitionKey);
            if (cmp == 0)
                cmp = reversed ? comparator.compare(merged.lastRowClustering, lastClustering)
                               : comparator.compare(lastClustering, merged.lastRowClustering);

            if (cmp == 0)
            {
                // the replica stopped at the end of a group, or of its data, not at a row or byte limit
                return replica != null && replica.rowsCounted < rowLimit && replica.bytesCounted < bytesLimit;
            }

            if (cmp < 0)
                return false;

            GroupMaker groupMaker = groupBySpec.newGroupMaker();
            groupMaker.isNewGroup(merged.lastRowPartitionKey, merged.lastRowClustering);
            return groupMaker.isNewGroup(partitionKey, lastClustering);
        }

        protected class GroupByAwareCounter extends Counter
        {
            private final GroupMaker groupMaker;

            protected final boolean countPartitionsWithOnlyStaticData;

            /**
             * The key of the partition being processed.
             */
            protected DecoratedKey currentPartitionKey;

            /**
             * The number of bytes counted so far.
             */
            protected int bytesCounted;

            /**
             * The number of rows counted so far.
             */
            protected int rowsCounted;

            /**
             * The number of rows counted so far in the current partition.
             */
            protected int rowsCountedInCurrentPartition;

            /**
             * The number of groups counted so far. A group is counted only once it is complete
             * (e.g the next one has been reached).
             */
            protected int groupCounted;

            /**
             * The number of groups in the current partition.
             */
            protected int groupInCurrentPartition;

            protected boolean hasUnfinishedGroup;

            protected boolean hasLiveStaticRow;

            protected int staticRowBytes;

            protected boolean hasReturnedRowsFromCurrentPartition;

            /**
             * The partition key of the last row counted.
             */
            protected DecoratedKey lastRowPartitionKey;

            /**
             * The clustering of the last row counted.
             */
            protected Clustering<?> lastRowClustering;

            private GroupByAwareCounter(long nowInSec,
                                        boolean assumeLiveData,
                                        boolean countPartitionsWithOnlyStaticData,
                                        boolean enforceStrictLiveness)
            {
                super(nowInSec, assumeLiveData, enforceStrictLiveness);
                this.groupMaker = groupBySpec.newGroupMaker(state);
                this.countPartitionsWithOnlyStaticData = countPartitionsWithOnlyStaticData;

                // If the end of the partition was reached at the same time than the row limit, the last group might
                // not have been counted yet. Due to that we need to guess, based on the state, if the previous group
                // is still open.
                hasUnfinishedGroup = state.hasClustering();
            }

            @Override
            public void applyToPartition(DecoratedKey partitionKey, Row staticRow)
            {
                if (logger.isTraceEnabled())
                    logger.trace("{} - GroupByAwareCounter.newPartition {} with state {}", hashCode(),
                                 ByteBufferUtil.bytesToHex(partitionKey.getKey()), state.partitionKey() != null ? ByteBufferUtil.bytesToHex(state.partitionKey()) : "null");

                if (partitionKey.getKey().equals(state.partitionKey()))
                {
                    // The only case were we could have state.partitionKey() equals to the partition key
                    // is if some of the partition rows have been returned in the previous page but the
                    // partition was not exhausted (as the state partition key has not been updated yet).
                    // Since we know we have returned rows, we know we have accounted for
                    // the static row if any already, so force hasLiveStaticRow to false so we make sure to not count it
                    // once more.
                    hasLiveStaticRow = false;
                    staticRowBytes = 0;
                    hasReturnedRowsFromCurrentPartition = true;
                    hasUnfinishedGroup = true;
                }
                else
                {
                    // We need to increment our count of groups if we have reached a new one and unless we had no new
                    // content added since we closed our last group (that is, if hasUnfinishedGroup). Note that we may get
                    // here with hasUnfinishedGroup == false in the following cases:
                    // * the partition limit was reached for the previous partition
                    // * the previous partition was containing only one static row
                    // * the rows of the last group of the previous partition were all marked as deleted
                    if (hasUnfinishedGroup && groupMaker.isNewGroup(partitionKey, Clustering.STATIC_CLUSTERING))
                    {
                        incrementGroupCount();
                        // If we detect, before starting the new partition, that we are done, we need to increase
                        // the per partition group count of the previous partition as the next page will start from
                        // there.
                        if (isDone())
                            incrementGroupInCurrentPartitionCount();
                        hasUnfinishedGroup = false;
                    }
                    hasReturnedRowsFromCurrentPartition = false;
                    hasLiveStaticRow = !staticRow.isEmpty() && isLive(staticRow);
                    staticRowBytes = hasLiveStaticRow ? staticRow.liveDataSize(nowInSec) : 0;
                }
                currentPartitionKey = partitionKey;
                // If we are done we need to preserve the groupInCurrentPartition and rowsCountedInCurrentPartition
                // because the pager need to retrieve the count associated to the last value it has returned.
                if (!isDone())
                {
                    groupInCurrentPartition = 0;
                    rowsCountedInCurrentPartition = 0;
                }
            }

            @Override
            protected Row applyToStatic(Row row)
            {
                if (logger.isTraceEnabled())
                    logger.trace("{} - GroupByAwareCounter.applyToStatic {}/{}",
                                 hashCode(),
                                 currentPartitionKey != null ? ByteBufferUtil.bytesToHex(currentPartitionKey.getKey()) : "null",
                                 row == null ? "null" : row.clustering().toString());

                // It's possible that we're "done" if the partition we just started bumped the number of groups (in
                // applyToPartition() above), in which case Transformation will still call this method. In that case, we
                // want to ignore the static row, it should (and will) be returned with the next page/group if needs be.
                if (enforceLimits && isDone())
                {
                    hasLiveStaticRow = false; // The row has not been returned
                    staticRowBytes = 0;
                    return Rows.EMPTY_STATIC_ROW;
                }
                return row;
            }

            @Override
            public Row applyToRow(Row row)
            {
                if (logger.isTraceEnabled())
                    logger.trace("{} - GroupByAwareCounter.applyToRow {}/{}",
                                 hashCode(),
                                 ByteBufferUtil.bytesToHex(currentPartitionKey.getKey()),
                                 row.clustering().toString());

                // We want to check if the row belongs to a new group even if it has been deleted. The goal being
                // to minimize the chances of having to go through the same data twice if we detect on the next
                // non deleted row that we have reached the limit.
                if (groupMaker.isNewGroup(currentPartitionKey, row.clustering()))
                {
                    if (hasUnfinishedGroup)
                    {
                        incrementGroupCount();
                        incrementGroupInCurrentPartitionCount();
                    }
                    hasUnfinishedGroup = false;
                }

                // That row may have made us increment the group count, which may mean we're done for this partition, in
                // which case we shouldn't count this row (it won't be returned).
                if (enforceLimits && isDoneForPartition())
                {
                    hasUnfinishedGroup = false;
                    return null;
                }

                if (isLive(row))
                {
                    hasUnfinishedGroup = true;
                    incrementRowCount(bytesLimit != NO_LIMIT ? row.liveDataSize(nowInSec) : 0);
                    hasReturnedRowsFromCurrentPartition = true;
                    lastRowPartitionKey = currentPartitionKey;
                    lastRowClustering = row.clustering();
                }

                return row;
            }

            @Override
            public int counted()
            {
                return groupCounted;
            }

            @Override
            public int countedInCurrentPartition()
            {
                return groupInCurrentPartition;
            }

            @Override
            public int bytesCounted()
            {
                return bytesCounted;
            }

            @Override
            public int rowsCounted()
            {
                return rowsCounted;
            }

            @Override
            public int rowsCountedInCurrentPartition()
            {
                return rowsCountedInCurrentPartition;
            }

            protected void incrementRowCount(int rowLiveSize)
            {
                rowsCountedInCurrentPartition++;
                rowsCounted++;
                bytesCounted += rowLiveSize;
                if (rowsCounted >= rowLimit || bytesCounted >= bytesLimit)
                    stop();
            }

            private void incrementGroupCount()
            {
                groupCounted++;
                if (groupCounted >= groupLimit)
                    stop();
            }

            private void incrementGroupInCurrentPartitionCount()
            {
                groupInCurrentPartition++;
                if (groupInCurrentPartition >= groupPerPartitionLimit)
                    stopInPartition();
            }

            @Override
            public boolean isDoneForPartition()
            {
                return isDone() || groupInCurrentPartition >= groupPerPartitionLimit;
            }

            @Override
            public boolean isDone()
            {
                return groupCounted >= groupLimit;
            }

            @Override
            public void onPartitionClose()
            {
                // Normally, we don't count static rows as from a CQL point of view, it will be merge with other
                // rows in the partition. However, if we only have the static row, it will be returned as one group
                // so count it.
                if (countPartitionsWithOnlyStaticData && hasLiveStaticRow && !hasReturnedRowsFromCurrentPartition)
                {
                    incrementRowCount(staticRowBytes);
                    incrementGroupCount();
                    incrementGroupInCurrentPartitionCount();
                    hasUnfinishedGroup = false;
                }
                super.onPartitionClose();
            }

            @Override
            public void onClose()
            {
                // Groups are only counted when the end of the group is reached.
                // The end of a group is detected by 2 ways:
                // 1) a new group is reached
                // 2) the end of the data is reached
                // We know that the end of the data is reached if the group limit has not been reached
                // and the number of rows counted is smaller than the internal page size.
                if (hasUnfinishedGroup && groupCounted < groupLimit && bytesCounted < bytesLimit && rowsCounted < rowLimit)
                {
                    incrementGroupCount();
                    incrementGroupInCurrentPartitionCount();
                }

                super.onClose();
            }

            @Override
            public String toString()
            {
                return String.format("%s(bytes=%s/%s, rows=%s/%s, partition-rows=%s/%s, groups=%s/%s, partition-groups=%s/%s)", this.getClass().getName(),
                                     bytesCounted(), bytesLimit, rowsCounted(), rowLimit, rowsCountedInCurrentPartition(), perPartitionLimit, groupCounted, groupLimit, groupInCurrentPartition, groupPerPartitionLimit);
            }
        }
    }

    private static class CQLGroupByPagingLimits extends CQLGroupByLimits
    {
        private final ByteBuffer lastReturnedKey;

        private final int lastReturnedKeyRemaining;

        public CQLGroupByPagingLimits(int groupLimit,
                                      int groupPerPartitionLimit,
                                      int bytesLimit,
                                      int rowLimit,
                                      AggregationSpecification groupBySpec,
                                      GroupingState state,
                                      ByteBuffer lastReturnedKey,
                                      int lastReturnedKeyRemaining)
        {
            super(groupLimit,
                  groupPerPartitionLimit,
                  bytesLimit,
                  rowLimit,
                  groupBySpec,
                  state);

            this.lastReturnedKey = lastReturnedKey;
            this.lastReturnedKeyRemaining = lastReturnedKeyRemaining;
        }

        @Override
        public Kind kind()
        {
            return Kind.CQL_GROUP_BY_PAGING_LIMIT;
        }

        @Override
        public DataLimits forPaging(PageSize pageSize)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public DataLimits forPaging(PageSize pageSize, ByteBuffer lastReturnedKey, int lastReturnedKeyRemaining)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public DataLimits forGroupByInternalPaging(GroupingState state)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isPagingContinuation()
        {
            return true;
        }

        @Override
        public Counter newCounter(long nowInSec, boolean assumeLiveData, boolean countPartitionsWithOnlyStaticData, boolean enforceStrictLiveness)
        {
            assert state == GroupingState.EMPTY_STATE || lastReturnedKey.equals(state.partitionKey());
            return new PagingGroupByAwareCounter(nowInSec, assumeLiveData, countPartitionsWithOnlyStaticData, enforceStrictLiveness);
        }

        @Override
        public DataLimits withoutState()
        {
            return new CQLGroupByLimits(groupLimit, groupPerPartitionLimit, bytesLimit, rowLimit, groupBySpec);
        }

        @Override
        public DataLimits withCountedLimit(int newCountedLimit)
        {
            return new CQLGroupByPagingLimits(newCountedLimit, groupPerPartitionLimit, bytesLimit, rowLimit, groupBySpec, state, lastReturnedKey, lastReturnedKeyRemaining);
        }

        @Override
        public DataLimits withBytesLimit(int bytesLimit)
        {
            return new CQLGroupByPagingLimits(groupLimit, groupPerPartitionLimit, bytesLimit, rowLimit, groupBySpec, state, lastReturnedKey, lastReturnedKeyRemaining);
        }



        private class PagingGroupByAwareCounter extends GroupByAwareCounter
        {
            private PagingGroupByAwareCounter(long nowInSec, boolean assumeLiveData, boolean countPartitionsWithOnlyStaticData, boolean enforceStrictLiveness)
            {
                super(nowInSec, assumeLiveData, countPartitionsWithOnlyStaticData, enforceStrictLiveness);
            }

            @Override
            public void applyToPartition(DecoratedKey partitionKey, Row staticRow)
            {
                if (logger.isTraceEnabled())
                    logger.trace("{} - CQLGroupByPagingLimits.applyToPartition {}",
                                 hashCode(), ByteBufferUtil.bytesToHex(partitionKey.getKey()));

                if (partitionKey.getKey().equals(lastReturnedKey))
                {
                    currentPartitionKey = partitionKey;
                    groupInCurrentPartition = groupPerPartitionLimit - lastReturnedKeyRemaining;
                    hasReturnedRowsFromCurrentPartition = true;
                    hasLiveStaticRow = false;
                    staticRowBytes = 0;
                    hasUnfinishedGroup = state.hasClustering();
                }
                else
                {
                    super.applyToPartition(partitionKey, staticRow);
                }
            }
        }

        @Override
        public String toString()
        {
            return new StringJoiner(", ", CQLGroupByPagingLimits.class.getSimpleName() + "[", "]")
                   .add("super=" + super.toString())
                   .add("lastReturnedKey=" + (lastReturnedKey != null ? ByteBufferUtil.bytesToHex(lastReturnedKey) : null))
                   .add("lastReturnedKeyRemaining=" + lastReturnedKeyRemaining)
                   .toString();
        }
    }

    public static class Serializer
    {
        /**
         * The DSE ordinal of a kind in the pre-4.0 layout of DSE 6 compatibility mode; the kinds DSE does not know (never
         * built by this software) cannot be sent to DSE.
         */
        private static int pre40DseCompatibilityOrdinal(Kind kind, int version)
        {
            if (kind.dseCompatibilityOrdinal == Kind.UNDEFINED)
                throw new IllegalStateException("DataLimits.Kind " + kind + " cannot be serialized at messaging version " + version);
            return kind.dseCompatibilityOrdinal;
        }

        public void serialize(DataLimits limits, DataOutputPlus out, int version, ClusteringComparator comparator) throws IOException
        {
            // VERSION_30 is used for migration only (DSE <-> CC compatibility is required), and the DSE 6 compatibility
            // mode speaks VERSION_3014 with DSE. DSE doesn't know THRIFT_LIMIT(2) and SUPER_COLUMN_COUNTING_LIMIT(3), so
            // DSE ordinals must be used here (DSE writes its own ordinals at OSS_3014 too). With the mode off,
            // VERSION_3014 keeps the ordinals of the enum and VERSION_30 its checks, as before the mode existed.
            // in the DSE 5.1 compatibility mode the pre-4.0 layout is Apache Cassandra 3.11's, which DSE 5.1 speaks:
            // the ordinals of the enum, GROUP BY at 4 and 5
            if (DseCompat.isPre40Layout(version) && DseCompat.isDse51())
                out.writeByte(limits.kind().ordinal());
            else if (DseCompat.isPre40Layout(version))
                out.writeByte(pre40DseCompatibilityOrdinal(limits.kind(), version));
            else if (version == MessagingService.VERSION_30)
                out.writeByte(limits.kind().dseCompatibilityOrdinal());
            else
                out.writeByte(limits.kind().ordinal());

            switch (limits.kind())
            {
                case CQL_LIMIT:
                case CQL_PAGING_LIMIT:
                    CQLLimits cqlLimits = (CQLLimits)limits;
                    out.writeUnsignedVInt32(cqlLimits.rowLimit);
                    out.writeUnsignedVInt32(cqlLimits.perPartitionLimit);
                    if (version >= MessagingService.VERSION_DS_10)
                        out.writeUnsignedVInt32(cqlLimits.bytesLimit);
                    out.writeBoolean(cqlLimits.isDistinct);
                    if (limits.kind() == Kind.CQL_PAGING_LIMIT)
                    {
                        CQLPagingLimits pagingLimits = (CQLPagingLimits)cqlLimits;
                        ByteBufferUtil.writeWithVIntLength(pagingLimits.lastReturnedKey, out);
                        out.writeUnsignedVInt32(pagingLimits.lastReturnedKeyRemaining);
                    }
                    break;
                case CQL_GROUP_BY_LIMIT:
                case CQL_GROUP_BY_PAGING_LIMIT:
                    CQLGroupByLimits groupByLimits = (CQLGroupByLimits) limits;
                    out.writeUnsignedVInt32(groupByLimits.groupLimit);
                    out.writeUnsignedVInt32(groupByLimits.groupPerPartitionLimit);
                    out.writeUnsignedVInt32(groupByLimits.rowLimit);
                    if (version >= MessagingService.VERSION_DS_10)
                        out.writeUnsignedVInt32(groupByLimits.bytesLimit);

                    AggregationSpecification groupBySpec = groupByLimits.groupBySpec;
                    AggregationSpecification.serializer.serialize(groupBySpec, out, version);

                    GroupingState.serializer.serialize(groupByLimits.state, out, version, comparator);

                    if (limits.kind() == Kind.CQL_GROUP_BY_PAGING_LIMIT)
                    {
                        CQLGroupByPagingLimits pagingLimits = (CQLGroupByPagingLimits) groupByLimits;
                        ByteBufferUtil.writeWithVIntLength(pagingLimits.lastReturnedKey, out);
                        out.writeUnsignedVInt32(pagingLimits.lastReturnedKeyRemaining);
                     }
                     break;
            }
        }

        public DataLimits deserialize(DataInputPlus in, int version, TableMetadata metadata) throws IOException
        {
            int ordinal = in.readUnsignedByte();
            Kind kind;
            if (DseCompat.isPre40Layout(version) && DseCompat.isDse51())
            {
                kind = ordinal < Kind.values().length ? Kind.values()[ordinal] : null;
                if (kind == null)
                    throw new IOException("Unknown DataLimits.Kind ordinal " + ordinal + " at messaging version " +
                                          version);
                // a DSE 5.1 coordinator sends these two for a Thrift query only
                if (kind == Kind.THRIFT_LIMIT || kind == Kind.SUPER_COLUMN_COUNTING_LIMIT)
                {
                    DseCompatRefusals.refused(DseCompat.REFUSED_DSE51_THRIFT_READ);
                    throw new DseRefusedMessageException("Received the Thrift limits " + kind + " (ordinal " + ordinal +
                                                         ") at messaging version " + version + ": a DSE 5.1 node " +
                                                         "forwards a query of a Thrift client, which this software " +
                                                         "does not serve; stop the Thrift clients (start_rpc: false " +
                                                         "on the DSE 5.1 nodes)");
                }
            }
            else if (DseCompat.isPre40Layout(version))
            {
                // an ordinal a DSE 6 peer sends for no kind is refused with an explicit error
                kind = ordinal < Kind.DSE_COMPATIBILITY_VALUES.length ? Kind.DSE_COMPATIBILITY_VALUES[ordinal] : null;
                if (kind == null)
                    throw new IOException("Unknown DataLimits.Kind ordinal " + ordinal + " at messaging version " + version);
            }
            else
            {
                kind = version == MessagingService.VERSION_30 ?
                       Kind.DSE_COMPATIBILITY_VALUES[ordinal] :
                       Kind.values()[ordinal];

                assert kind != null : "Unknown DataLimits.Kind with ordinal " + ordinal + " and version " + version;
            }

            switch (kind)
            {
                case CQL_LIMIT:
                case CQL_PAGING_LIMIT:
                {
                    int rowLimit = in.readUnsignedVInt32();
                    int perPartitionLimit = in.readUnsignedVInt32();
                    int bytesLimit = version >= MessagingService.VERSION_DS_10 ? (int) in.readUnsignedVInt() : NO_LIMIT;
                    boolean isDistinct = in.readBoolean();
                    if (kind == Kind.CQL_LIMIT)
                        return cqlLimits(bytesLimit, rowLimit, perPartitionLimit, isDistinct);
                    ByteBuffer lastKey = ByteBufferUtil.readWithVIntLength(in);
                    int lastRemaining = in.readUnsignedVInt32();
                    return new CQLPagingLimits(bytesLimit, rowLimit, perPartitionLimit, isDistinct, lastKey, lastRemaining);
                }
                case CQL_GROUP_BY_LIMIT:
                case CQL_GROUP_BY_PAGING_LIMIT:
                {
                    int groupLimit = in.readUnsignedVInt32();
                    int groupPerPartitionLimit = in.readUnsignedVInt32();
                    int rowLimit = in.readUnsignedVInt32();
                    int bytesLimit = version >= MessagingService.VERSION_DS_10 ? (int) in.readUnsignedVInt() : NO_LIMIT;

                    AggregationSpecification groupBySpec = AggregationSpecification.serializer.deserialize(in, version, metadata);

                    GroupingState state = GroupingState.serializer.deserialize(in, version, metadata.comparator);

                    if (kind == Kind.CQL_GROUP_BY_LIMIT)
                        return new CQLGroupByLimits(groupLimit,
                                                    groupPerPartitionLimit,
                                                    bytesLimit,
                                                    rowLimit,
                                                    groupBySpec,
                                                    state);

                    ByteBuffer lastKey = ByteBufferUtil.readWithVIntLength(in);
                    int lastRemaining = in.readUnsignedVInt32();
                    return new CQLGroupByPagingLimits(groupLimit,
                                                      groupPerPartitionLimit,
                                                      bytesLimit,
                                                      rowLimit,
                                                      groupBySpec,
                                                      state,
                                                      lastKey,
                                                      lastRemaining);
                }
            }
            throw new AssertionError();
        }

        public long serializedSize(DataLimits limits, int version, ClusteringComparator comparator)
        {
            long size = TypeSizes.sizeof((byte) limits.kind().ordinal());
            switch (limits.kind())
            {
                case CQL_LIMIT:
                case CQL_PAGING_LIMIT:
                    CQLLimits cqlLimits = (CQLLimits) limits;
                    size += TypeSizes.sizeofUnsignedVInt(cqlLimits.rowLimit);
                    size += TypeSizes.sizeofUnsignedVInt(cqlLimits.perPartitionLimit);
                    if (version >= MessagingService.VERSION_DS_10)
                        size += TypeSizes.sizeofUnsignedVInt(cqlLimits.bytesLimit);
                    size += TypeSizes.sizeof(cqlLimits.isDistinct);
                    if (limits.kind() == Kind.CQL_PAGING_LIMIT)
                    {
                        CQLPagingLimits pagingLimits = (CQLPagingLimits) cqlLimits;
                        size += ByteBufferUtil.serializedSizeWithVIntLength(pagingLimits.lastReturnedKey);
                        size += TypeSizes.sizeofUnsignedVInt(pagingLimits.lastReturnedKeyRemaining);
                    }
                    break;
                case CQL_GROUP_BY_LIMIT:
                case CQL_GROUP_BY_PAGING_LIMIT:
                    CQLGroupByLimits groupByLimits = (CQLGroupByLimits) limits;
                    size += TypeSizes.sizeofUnsignedVInt(groupByLimits.groupLimit);
                    size += TypeSizes.sizeofUnsignedVInt(groupByLimits.groupPerPartitionLimit);
                    size += TypeSizes.sizeofUnsignedVInt(groupByLimits.rowLimit);
                    if (version >= MessagingService.VERSION_DS_10)
                        size += TypeSizes.sizeofUnsignedVInt(groupByLimits.bytesLimit);

                    AggregationSpecification groupBySpec = groupByLimits.groupBySpec;
                    size += AggregationSpecification.serializer.serializedSize(groupBySpec, version);

                    size += GroupingState.serializer.serializedSize(groupByLimits.state, version, comparator);

                    if (limits.kind() == Kind.CQL_GROUP_BY_PAGING_LIMIT)
                    {
                        CQLGroupByPagingLimits pagingLimits = (CQLGroupByPagingLimits) groupByLimits;
                        size += ByteBufferUtil.serializedSizeWithVIntLength(pagingLimits.lastReturnedKey);
                        size += TypeSizes.sizeofUnsignedVInt(pagingLimits.lastReturnedKeyRemaining);
                    }
                    break;
                default:
                    throw new AssertionError();
            }
            return size;
        }
    }
}
