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
import java.util.Iterator;
import java.util.NavigableSet;

import javax.annotation.Nullable;

import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.db.*;
import org.apache.cassandra.db.rows.*;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.utils.redaction.Redactable;
import org.apache.cassandra.utils.redaction.Redaction;

/**
 * In-memory representation of a Partition.
 *
 * Note that most of the storage engine works through iterators (UnfilteredPartitionIterator) to
 * avoid "materializing" a full partition/query response in memory as much as possible,
 * and so Partition objects should be use as sparingly as possible. There is a couple
 * of cases where we do need to represent partition in-memory (memtables and row cache).
 */
public interface Partition extends Redactable
{
    public TableMetadata metadata();
    public DecoratedKey partitionKey();
    public DeletionTime partitionLevelDeletion();

    public RegularAndStaticColumns columns();

    public EncodingStats stats();

    /**
     * Whether the partition object has no informations at all, including any deletion informations.
     */
    public boolean isEmpty();

    /**
     * Whether the partition object has any rows, excluding the static row.
     * This may be false but partition still be non-empty if it has a deletion or a non-empty static row.
     */
    boolean hasRows();

    /**
     * Returns the number of rows in this partition, excluding the static row.
     */
    int rowCount();

    /**
     * Returns an iterator over the rows of this partition excluding the static row.
     */
    Iterator<Row> rowIterator();

    /**
     * Returns the collection of rows of this partition excluding the static row as an iterable.
     */
    default Iterable<Row> rows()
    {
        return this::rowIterator;
    }

    Row staticRow();

    /**
     * Returns the last non-static row in the partition.
     */
    Row lastRow();

    /**
     * Returns the row corresponding to the provided clustering, or null if there is no such row.
     *
     * @param clustering clustering key to search
     * @return Row corresponding to the clustering, it's either null or non-empty row. Note that the returned row can
     * be fully deleted (i.e. contain only a row deletion timestamp). The method will return a deleted row also in
     * the case where no row exists for the given clustering, but it is covered under a range deletion.
     */
    public @Nullable Row getRow(Clustering<?> clustering);

    /**
     * Returns an UnfilteredRowIterator over all the rows/RT contained by this partition.
     */
    public UnfilteredRowIterator unfilteredIterator();

    /**
     * Returns an UnfilteredRowIterator over the rows/RT contained by this partition
     * selected by the provided slices.
     */
    public UnfilteredRowIterator unfilteredIterator(ColumnFilter columns, Slices slices, boolean reversed);

    /**
     * Returns an UnfilteredRowIterator over the rows/RT contained by this partition
     * selected by the provided clusterings.
     */
    public UnfilteredRowIterator unfilteredIterator(ColumnFilter columns, NavigableSet<Clustering<?>> clusteringsInQueryOrder, boolean reversed);

    @Override
    default String toString(Redaction redaction)
    {
        return toString(this, redaction);
    }

    static String toString(Partition p, Redaction redaction)
    {
        return toString(p, true, redaction);
    }

    static String toString(Partition p, boolean includeFullDetails, Redaction redaction)
    {
        StringBuilder sb = new StringBuilder();
        TableMetadata metadata = p.metadata();

        // partition key
        ByteBuffer key = p.partitionKey().getKey();
        if (includeFullDetails)
        {
            sb.append(String.format("[%s.%s] key=%s partition_deletion=%s columns=%s",
                                    metadata.keyspace,
                                    metadata.name,
                                    metadata.partitionKeyType.getString(key, redaction),
                                    p.partitionLevelDeletion(),
                                    p.columns()));
        }
        else
        {
            sb.append("key=").append(metadata.partitionKeyType.getString(key, redaction));
        }

        // static row
        if (p.staticRow() != Rows.EMPTY_STATIC_ROW)
            sb.append("\n    ").append(p.staticRow().toString(metadata, true, includeFullDetails, redaction));

        // regular rows/tombstones
        try (UnfilteredRowIterator iter = p.unfilteredIterator())
        {
            while (iter.hasNext())
                sb.append("\n    ").append(iter.next().toString(metadata, true, includeFullDetails, redaction));
        }

        return sb.toString();
    }
}
