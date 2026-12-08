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

package org.apache.cassandra.io.sstable.compaction;

import java.io.IOException;

import com.google.common.util.concurrent.RateLimiter;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBoundOrBoundary;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.UnfilteredValidation;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.UnfilteredSerializer;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.vint.VIntCoding;

/**
 * Cursor over sstable data files.
 * Supports both BIG and BTI formats (which differ only in index and whose data file formats are identical).
 */
public class SortedStringTableCursor implements SSTableCursor
{
    private final RandomAccessReader dataFile;
    private final SSTableReader sstable;
    private final DeserializationHelper helper;
    private final SerializationHeader header;

    private DecoratedKey partitionKey;
    private ClusteringPrefix<?> clusteringKey;

    private int rowFlags;
    private int currentColumnIndex;
    private int columnsToRead;
    private ColumnMetadata[] columns;
    private final ColumnMetadata[] columnsReusableArray;
    private final ColumnMetadata[] regularColumns;
    private final ColumnMetadata[] staticColumns;
    private ColumnMetadata columnMetadata;
    private int cellsLeftInColumn;
    private Cell<byte[]> currentCell;

    private DeletionTime partitionLevelDeletion;
    private DeletionTime activeRangeDeletion;
    private DeletionTime rowLevelDeletion;
    private LivenessInfo rowLivenessInfo;
    private DeletionTime complexColumnDeletion;

    private final long endPosition;
    private final long startPosition;

    private Type currentType = Type.UNINITIALIZED;

    public SortedStringTableCursor(SSTableReader sstable)
    {
        this(sstable, sstable.openDataReader(ReadPattern.SEQUENTIAL), null);
    }

    public SortedStringTableCursor(SSTableReader sstable, Range<Token> range)
    {
        this(sstable, sstable.openDataReader(ReadPattern.SEQUENTIAL), range);
    }

    public SortedStringTableCursor(SSTableReader sstable, Range<Token> tokenRange, RateLimiter limiter)
    {
        this(sstable, sstable.openDataReader(limiter, ReadPattern.SEQUENTIAL), tokenRange);
    }

    public SortedStringTableCursor(SSTableReader sstable, RandomAccessReader dataFile, Range<Token> tokenRange)
    {
        try
        {
            this.dataFile = dataFile;
            this.header = sstable.header;
            this.helper = new DeserializationHelper(sstable.metadata(), sstable.descriptor.version.correspondingMessagingVersion(), DeserializationHelper.Flag.LOCAL);
            this.sstable = sstable;
            this.activeRangeDeletion = DeletionTime.LIVE;
            this.regularColumns = toArray(header.columns(false));
            this.staticColumns = toArray(header.columns(true));
            this.columnsReusableArray = new ColumnMetadata[Math.max(regularColumns.length, staticColumns.length)];

            SSTableReader.PartitionPositionBounds bounds = tokenRange == null ? sstable.getPositionsForFullRange()
                                                                              : sstable.getPositionsForBounds(Range.makeRowRange(tokenRange));
            if (bounds != null)
            {
                this.startPosition = bounds.lowerPosition;
                this.endPosition = bounds.upperPosition;
            }
            else
            {
                // The range is empty. Rather than fail, use empty bounds at the start of the data, which will not
                // return any data (a zero-copy slice cannot seek to 0).
                this.endPosition = this.startPosition = sstable.getDataFileSliceDescriptor().dataStart;
            }
        }
        catch (Throwable t)
        {
            dataFile.close();
            throw t;
        }
    }

    private static ColumnMetadata[] toArray(Columns columns)
    {
        ColumnMetadata[] array = new ColumnMetadata[columns.size()];
        int index = 0;
        for (ColumnMetadata cm : columns)
            array[index++] = cm;
        assert index == array.length;
        return array;
    }

    private boolean consumePartitionHeader() throws IOException
    {
        if (dataFile.getFilePointer() == endPosition)
        {
            currentType = Type.EXHAUSTED;
            return false;
        }
        else if (dataFile.getFilePointer() > endPosition)
        {
            throw new IOException(String.format("Consuming partition header at %s, but end position is %s",
                                                dataFile.getFilePointer(), endPosition));
        }

        currentType = Type.PARTITION;
        partitionKey = sstable.decorateKey(ByteBufferUtil.readWithShortLength(dataFile));
        partitionLevelDeletion = DeletionTime.getSerializer(sstable.descriptor.version).deserialize(dataFile);
        if (!partitionLevelDeletion.validate())
            UnfilteredValidation.handleInvalid(sstable.metadata(), partitionKey, sstable, "partitionLevelDeletion="+partitionLevelDeletion.toString());
        if (!activeRangeDeletion.isLive())
            throw new IOException(String.format("Invalid active range tombstone at the beginning of partition %s: %s",
                                                partitionKey.toString(),
                                                activeRangeDeletion));
        rowLevelDeletion = null;
        rowLivenessInfo = null;
        complexColumnDeletion = null;
        currentCell = null;
        columnMetadata = null;
        clusteringKey = null;
        return true;
    }

    private boolean consumeUnfilteredHeader() throws IOException
    {
        boolean haveData;
        do
        {
            rowFlags = dataFile.readUnsignedByte();
            if (UnfilteredSerializer.isEndOfPartition(rowFlags))
                return false;

            int rowExtendedFlags = UnfilteredSerializer.readExtendedFlags(dataFile, rowFlags);

            switch (UnfilteredSerializer.kind(rowFlags))
            {
                case ROW:
                    haveData = consumeRowHeader(rowExtendedFlags);
                    currentType = Type.ROW;
                    break;
                case RANGE_TOMBSTONE_MARKER:
                    haveData = consumeRangeTombstoneMarker();
                    currentType = Type.RANGE_TOMBSTONE;
                    break;
                default:
                    throw new AssertionError();
            }
        }
        while (!haveData);
        complexColumnDeletion = null;
        currentCell = null;
        columnMetadata = null;
        return true;
    }

    private boolean consumeRangeTombstoneMarker() throws IOException
    {
        ClusteringBoundOrBoundary<?> bound = ClusteringBoundOrBoundary.serializer.deserialize(dataFile, helper.version, header.clusteringTypes());

        if (header.isForSSTable())
        {
            dataFile.readUnsignedVInt(); // marker size
            dataFile.readUnsignedVInt(); // previous unfiltered size
        }

        if (bound.kind().isEnd())
        {
            DeletionTime endDeletion = header.readDeletionTime(dataFile);
            if (!endDeletion.equals(activeRangeDeletion))
                throw new IOException(String.format("Invalid tombstone end boundary in partition %s, expected %s was %s",
                                                    partitionKey.toString(),
                                                    activeRangeDeletion,
                                                    endDeletion));
        }

        if (bound.kind().isStart())
            rowLevelDeletion = header.readDeletionTime(dataFile);
        else
            rowLevelDeletion = DeletionTime.LIVE;

        if (!rowLevelDeletion.validate())
            UnfilteredValidation.handleInvalid(sstable.metadata(), partitionKey, sstable, "rowLevelDeletion="+rowLevelDeletion.toString());

        clusteringKey = bound;
        return true;
    }

    /**
     * @return false if empty
     * @throws IOException
     */
    private boolean consumeRowHeader(int rowExtendedFlags) throws IOException
    {
        boolean isStatic = UnfilteredSerializer.isStatic(rowExtendedFlags);

        if (isStatic)
        {
            if (!header.hasStatic())
                throw new IOException(String.format("Static row encountered in partition %s on table without static columns",
                                                    partitionKey.toString()));

            clusteringKey = Clustering.STATIC_CLUSTERING;
        }
        else
            clusteringKey = Clustering.serializer.deserialize(dataFile, helper.version, header.clusteringTypes());

        if (header.isForSSTable())
        {
            dataFile.readUnsignedVInt(); // Skip row size
            dataFile.readUnsignedVInt(); // previous unfiltered size
        }

        boolean hasTimestamp = (rowFlags & UnfilteredSerializer.HAS_TIMESTAMP) != 0;
        boolean hasTTL = (rowFlags & UnfilteredSerializer.HAS_TTL) != 0;
        boolean hasDeletion = (rowFlags & UnfilteredSerializer.HAS_DELETION) != 0;
        // shadowable deletions are obsolete
        boolean hasAllColumns = (rowFlags & UnfilteredSerializer.HAS_ALL_COLUMNS) != 0;
        ColumnMetadata[] headerColumns = isStatic ? staticColumns : regularColumns;

        if (hasTimestamp)
        {
            long timestamp = header.readTimestamp(dataFile);
            int ttl = hasTTL ? header.readTTL(dataFile) : LivenessInfo.NO_TTL;
            long localDeletionTime = hasTTL ? header.readLocalDeletionTime(dataFile) : LivenessInfo.NO_EXPIRATION_TIME;
            localDeletionTime = Cell.decodeLocalDeletionTime(localDeletionTime, ttl, helper);
            rowLivenessInfo = LivenessInfo.withExpirationTime(timestamp, ttl, localDeletionTime);
            if (rowLivenessInfo.isExpiring() && (rowLivenessInfo.ttl() < 0 || rowLivenessInfo.localExpirationTime() < 0))
                UnfilteredValidation.handleInvalid(sstable.metadata(), partitionKey, sstable, "rowLivenessInfo="+rowLivenessInfo.toString());
        }
        else
            rowLivenessInfo = LivenessInfo.EMPTY;

        if (hasDeletion)
        {
            rowLevelDeletion = header.readDeletionTime(dataFile);
            if (!rowLevelDeletion.validate())
                UnfilteredValidation.handleInvalid(sstable.metadata(), partitionKey, sstable, "rowLevelDeletion="+rowLevelDeletion.toString());
        }
        else
            rowLevelDeletion = DeletionTime.LIVE;

        if (hasAllColumns)
        {
            columns = headerColumns;
            columnsToRead = headerColumns.length;
        }
        else
        {
            columns = columnsReusableArray;
            columnsToRead = Columns.serializer.deserializeSubset(headerColumns, dataFile, columns);
        }

        if (!hasTimestamp && !hasDeletion && columnsToRead == 0)
            return false;

        this.cellsLeftInColumn = 0;
        this.currentColumnIndex = 0;
        return true;
    }

    public boolean consumeColumn() throws IOException
    {
        while (true)
        {
            if (cellsLeftInColumn == 0)
            {
                if (currentColumnIndex == columnsToRead)
                    return false;

                columnMetadata = columns[currentColumnIndex++];
                assert helper.includes(columnMetadata);  // we are fetching all columns
                if (columnMetadata.isComplex())
                {
                    helper.startOfComplexColumn(columnMetadata);
                    DeletionTime complexDeletion = DeletionTime.LIVE;
                    if ((rowFlags & UnfilteredSerializer.HAS_COMPLEX_DELETION) != 0)
                    {
                        complexDeletion = header.readDeletionTime(dataFile);
                        if (!complexDeletion.validate())
                            UnfilteredValidation.handleInvalid(sstable.metadata(), partitionKey, sstable,
                                                               "complexColumnDeletion="+complexDeletion.toString()+" column="+columnMetadata.name);
                        if (helper.isDroppedComplexDeletion(complexDeletion))
                            complexDeletion = DeletionTime.LIVE;
                    }

                    cellsLeftInColumn = (int) dataFile.readUnsignedVInt();

                    currentType = Type.COMPLEX_COLUMN;
                    complexColumnDeletion = complexDeletion;
                    return true;
                    // not issuing helper.endOfComplexColumn, but that should be okay
                }
                else
                {
                    currentType = Type.SIMPLE_COLUMN;
                    Cell<byte[]> cell = Cell.serializer.deserialize(dataFile, rowLivenessInfo, columnMetadata, header, helper, ByteArrayAccessor.instance);
                    if (cell.hasInvalidDeletions())
                        UnfilteredValidation.handleInvalid(sstable.metadata(), partitionKey, sstable, cell.toString());
                    if (!helper.isDropped(cell, false))
                    {
                        currentCell = cell;
                        return true;
                    }
                }
            }
        }
    }

    public boolean consumeComplexCell() throws IOException
    {
        while (cellsLeftInColumn > 0)
        {
            --cellsLeftInColumn;
            Cell<byte[]> cell = Cell.serializer.deserialize(dataFile, rowLivenessInfo, columnMetadata, header, helper, ByteArrayAccessor.instance);
            if (cell.hasInvalidDeletions())
                UnfilteredValidation.handleInvalid(sstable.metadata(), partitionKey, sstable, cell.toString());
            if (!helper.isDropped(cell, true))
            {
                currentType = Type.COMPLEX_COLUMN_CELL;
                currentCell = cell;
                return true;
            }
        }
        return false;
    }

    public Type advance()
    {
        if (currentType == Type.RANGE_TOMBSTONE)
            activeRangeDeletion = rowLevelDeletion;

        try
        {
            switch (currentType)
            {
                case EXHAUSTED:
                    throw new IllegalStateException("Cursor advanced after exhaustion.");
                case COMPLEX_COLUMN_CELL:
                case COMPLEX_COLUMN:
                    if (consumeComplexCell())
                        return currentType;
                    // else fall through
                case SIMPLE_COLUMN:
                case ROW:
                    if (consumeColumn())
                        return currentType;
                    // else fall through
                case RANGE_TOMBSTONE:
                case PARTITION:
                    if (consumeUnfilteredHeader())
                        return currentType;

                    consumePartitionHeader();
                    return currentType;
                case UNINITIALIZED:
                    dataFile.seek(this.startPosition);
                    consumePartitionHeader();
                    return currentType;
                default:
                    throw new AssertionError();
            }
        }
        catch (CorruptSSTableException e)
        {
            sstable.markSuspect();
            throw e;
        }
        catch (IOException | IndexOutOfBoundsException | VIntCoding.VIntOutOfRangeException | AssertionError e)
        {
            sstable.markSuspect();
            throw new CorruptSSTableException(e, dataFile.getFile().path());
        }
    }

    public Type type()
    {
        return currentType;
    }

    public DecoratedKey partitionKey()
    {
        return partitionKey;
    }

    public DeletionTime partitionLevelDeletion()
    {
        return partitionLevelDeletion;
    }

    public ClusteringPrefix<?> clusteringKey()
    {
        return clusteringKey;
    }

    public LivenessInfo clusteringKeyLivenessInfo()
    {
        return rowLivenessInfo;
    }

    public DeletionTime rowLevelDeletion()
    {
        return rowLevelDeletion;
    }

    public DeletionTime activeRangeDeletion()
    {
        return activeRangeDeletion;
    }

    public DeletionTime complexColumnDeletion()
    {
        return complexColumnDeletion;
    }

    public ColumnMetadata column()
    {
        return columnMetadata;
    }

    public Cell<byte[]> cell()
    {
        return currentCell;
    }

    public long bytesProcessed()
    {
        return dataFile.getFilePointer() - startPosition;
    }

    public long bytesTotal()
    {
        return endPosition - startPosition;
    }

    public void close()
    {
        FileUtils.closeQuietly(dataFile);
    }
}
