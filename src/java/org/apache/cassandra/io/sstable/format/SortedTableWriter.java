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

package org.apache.cassandra.io.sstable.format;

import java.io.IOException;
import java.nio.BufferOverflowException;
import java.util.Collection;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionPurger;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.writers.SSTableDataSink;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.PartitionSerializationException;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnwritableDroppedColumnException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.CompressedSequentialWriter;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.DataPosition;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Transactional;

import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/**
 * A generic implementation of a writer which assumes the existence of some partition index and bloom filter.
 */
@NotThreadSafe
public abstract class SortedTableWriter<P extends SortedTablePartitionWriter, I extends SortedTableWriter.AbstractIndexWriter> extends SSTableWriter implements SSTableDataSink
{
    private final static Logger logger = LoggerFactory.getLogger(SortedTableWriter.class);
    private final boolean isInternalKeyspace;

    // TODO dataWriter is not needed to be directly accessible - we can access everything we need for the dataWriter
    //   from a partition writer
    protected final SequentialWriter dataWriter;
    protected final I indexWriter;
    protected final P partitionWriter;
    private final FileHandle.Builder dataFileBuilder = StorageProvider.instance.fileHandleBuilderFor(descriptor, Components.DATA);
    private DecoratedKey lastWrittenKey;
    private DataPosition dataMark;
    private long lastEarlyOpenLength;
    private final Supplier<Double> crcCheckChanceSupplier;

    private Throwable failure = null;

    public SortedTableWriter(Builder<P, I, ?, ?> builder, LifecycleNewTracker lifecycleNewTracker, SSTable.Owner owner)
    {
        super(builder, lifecycleNewTracker, owner);

        TableMetadataRef ref = builder.getTableMetadataRef();
        crcCheckChanceSupplier = () -> ref.getLocal().params.crcCheckChance;
        SequentialWriter dataWriter = null;
        I indexWriter = null;
        P partitionWriter = null;
        try
        {
            dataWriter = builder.openDataWriter();
            checkNotNull(dataWriter);

            indexWriter = builder.openIndexWriter(dataWriter);
            checkNotNull(indexWriter);

            partitionWriter = builder.openPartitionWriter(dataWriter, indexWriter);
            checkNotNull(partitionWriter);

            this.dataWriter = dataWriter;
            this.indexWriter = indexWriter;
            this.partitionWriter = partitionWriter;
            this.isInternalKeyspace = SchemaConstants.isInternalKeyspace(metadata.keyspace);
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, partitionWriter, indexWriter, dataWriter);
            handleConstructionFailure(ex);
            failure = ex;
            throw ex;
        }
    }

    private void assertNotBroken()
    {
        if (failure != null)
            throw new AssertionError("Cannot use a broken writer", failure);
    }

    /**
     * Appends partition data to this writer.
     *
     * @param partition the partition to write
     * @return the created index entry if something was written, that is if {@code iterator} wasn't empty,
     * {@code null} otherwise.
     * @throws FSWriteError if write to the dataFile fails
     */
    @Override
    public final AbstractRowIndexEntry append(UnfilteredRowIterator partition)
    {
        assertNotBroken();

        if (partition.isEmpty())
            return null;

        try
        {
            if (!startPartition(partition.partitionKey(), partition.partitionLevelDeletion()))
                return null;

            AbstractRowIndexEntry indexEntry;
            if (header.hasStatic())
                addStaticRow(partition.partitionKey(), partition.staticRow());

            while (partition.hasNext())
                addUnfiltered(partition.partitionKey(), partition.next());

            indexEntry = endPartition(partition.partitionKey(), partition.partitionLevelDeletion());

            return indexEntry;
        }
        catch (BufferOverflowException boe)
        {
            failure = boe;
            throw new PartitionSerializationException(partition, boe);
        }
        catch (IOException e)
        {
            failure = e;
            throw new FSWriteError(e, getFilename());
        }
    }

    @Override
    public final void addUnfiltered(Unfiltered unfiltered)
    {
        assertNotBroken();

        try
        {
            if (unfiltered.isRow())
            {
                Row row = (Row) unfiltered;
                if (row.isStatic())
                    addStaticRow(requireNonNull(partitionWriter.getLastKey()), row);
                else
                    addRow(requireNonNull(partitionWriter.getLastKey()), row);
            }
            else
            {
                addRangeTomstoneMarker((RangeTombstoneMarker) unfiltered);
            }
        }
        catch (UnwritableDroppedColumnException ex)
        {
            // the data, not the disk: no disk failure policy
            failure = ex;
            throw ex;
        }
        catch (IOException | RuntimeException ex)
        {
            failure = ex;
            throw new FSWriteError(ex, getFilename());
        }
    }

    @Override
    public final AbstractRowIndexEntry endPartition()
    {
        assertNotBroken();

        try
        {
            return endPartition(requireNonNull(partitionWriter.getLastKey()), partitionWriter.getLastPartitionLevelDeletion());
        }
        catch (IOException | RuntimeException ex)
        {
            failure = ex;
            throw new FSWriteError(ex, getFilename());
        }
    }

    private boolean verifyPartition(DecoratedKey key)
    {
        assert key != null : "Keys must not be null"; // empty keys ARE allowed b/c of indexed column values

        if (key.getKey().remaining() > FBUtilities.MAX_UNSIGNED_SHORT)
        {
            logger.error("Key size {} exceeds maximum of {}, skipping row", key.getKey().remaining(), FBUtilities.MAX_UNSIGNED_SHORT);
            return false;
        }

        if (lastWrittenKey != null && lastWrittenKey.compareTo(key) >= 0)
            throw new AssertionError("Last written key " + lastWrittenKey + " >= current key " + key + " writing into " + getDataFile());

        return true;
    }

    @Override
    public boolean startPartition(DecoratedKey key, DeletionTime partitionLevelDeletion) throws IOException
    {
        assertNotBroken();

        if (!verifyPartition(key))
            return false;

        try
        {
            partitionWriter.start(key, partitionLevelDeletion);
            metadataCollector.updatePartitionDeletion(partitionLevelDeletion);

            onStartPartition(key);
        }
        catch (IOException | RuntimeException ex)
        {
            failure = ex;
            throw ex;
        }

        return true;
    }

    private void addStaticRow(DecoratedKey key, Row row) throws IOException
    {
        guardCollectionSize(key, row);

        partitionWriter.addStaticRow(row);
        if (!row.isEmpty())
            Rows.collectStats(row, metadataCollector);

        onStaticRow(row);
    }

    private void addUnfiltered(DecoratedKey key, Unfiltered unfiltered) throws IOException
    {
        if (unfiltered.isRow())
            addRow(key, (Row) unfiltered);
        else
            addRangeTomstoneMarker((RangeTombstoneMarker) unfiltered);
    }

    private void addRow(DecoratedKey key, Row row) throws IOException
    {
        guardCollectionSize(key, row);

        partitionWriter.addUnfiltered(row);
        metadataCollector.updateClusteringValues(row.clustering());
        Rows.collectStats(row, metadataCollector);

        onRow(row);
    }

    private void addRangeTomstoneMarker(RangeTombstoneMarker marker) throws IOException
    {
        partitionWriter.addUnfiltered(marker);

        metadataCollector.updateClusteringValuesByBoundOrBoundary(marker.clustering());
        if (marker.isBoundary())
        {
            RangeTombstoneBoundaryMarker bm = (RangeTombstoneBoundaryMarker) marker;
            metadataCollector.update(bm.endDeletionTime());
            metadataCollector.update(bm.startDeletionTime());
        }
        else
        {
            metadataCollector.update(((RangeTombstoneBoundMarker) marker).deletionTime());
        }

        onRangeTombstoneMarker(marker);
    }

    private AbstractRowIndexEntry endPartition(DecoratedKey key, DeletionTime partitionLevelDeletion) throws IOException
    {
        long finishResult = partitionWriter.finish();

        long endPosition = dataWriter.position();
        long rowSize = endPosition - partitionWriter.getInitialPosition();
        guardPartitionThreshold(Guardrails.partitionSize, key, rowSize);
        guardPartitionThreshold(Guardrails.partitionTombstones, key, metadataCollector.totalTombstones);
        metadataCollector.addPartitionSizeInBytes(rowSize);
        metadataCollector.addKey(key.getKey());
        metadataCollector.addCellPerPartitionCount();

        lastWrittenKey = key;
        last = lastWrittenKey;
        if (first == null)
            first = lastWrittenKey;

        if (logger.isTraceEnabled())
            logger.trace("wrote {} at {}", key, endPosition);

        return createRowIndexEntry(key, partitionLevelDeletion, finishResult);
    }

    protected void onStartPartition(DecoratedKey key)
    {
        notifyObservers(o -> o.startPartition(key, partitionWriter.getInitialPosition(), partitionWriter.getInitialPosition()));
    }

    protected void onStaticRow(Row row)
    {
        notifyObservers(o -> o.staticRow(row));
    }

    protected void onRow(Row row)
    {
        notifyObservers(o -> o.nextUnfilteredCluster(row));
    }

    protected void onRangeTombstoneMarker(RangeTombstoneMarker marker)
    {
        notifyObservers(o -> o.nextUnfilteredCluster(marker));
    }

    protected abstract AbstractRowIndexEntry createRowIndexEntry(DecoratedKey key, DeletionTime partitionLevelDeletion, long finishResult) throws IOException;

    protected final void notifyObservers(Consumer<SSTableFlushObserver> action)
    {
        if (observers != null && !observers.isEmpty())
            observers.forEach(action);
    }

    @Override
    public void mark()
    {
        dataMark = dataWriter.mark();
        indexWriter.mark();
    }

    @Override
    public void resetAndTruncate()
    {
        // Unlike the BTI index files (see BtiTableWriter.IndexWriter.resetAndTruncate), the data file needs no chunk
        // cache invalidation here for the readers opened afterwards to see fresh content. A reader opened early only
        // reads the data file below its length, which is the start of a partition written before the mark, so the
        // only cached chunk that can hold content at or past the mark is the one containing the length of the latest
        // early open, lastEarlyOpenLength (the mark is in it, or it was partial on disk when read). openDataFile
        // invalidates exactly that chunk, by position, at the next open, early or final, before the new handle is
        // used; the same holds after a truncation of an uncompressed file makes the following flushes unaligned, as
        // early open lengths are partition boundaries, unaligned anyway.
        dataWriter.resetAndTruncate(dataMark);
        partitionWriter.reset();
        indexWriter.resetAndTruncate();
    }

    @Override
    protected SSTableWriter.TransactionalProxy txnProxy()
    {
        return new TransactionalProxy(() -> FBUtilities.immutableListWithFilteredNulls(indexWriter, dataWriter));
    }

    protected class TransactionalProxy extends SSTableWriter.TransactionalProxy
    {
        public TransactionalProxy(Supplier<ImmutableList<Transactional>> transactionals)
        {
            super(transactionals);
        }

        @Override
        protected Throwable doPostCleanup(Throwable accumulate)
        {
            accumulate = Throwables.close(accumulate, partitionWriter);
            accumulate = super.doPostCleanup(accumulate);
            return accumulate;
        }
    }

    @Override
    public long getFilePointer()
    {
        return dataWriter.position();
    }

    @Override
    public long getOnDiskFilePointer()
    {
        return dataWriter.getOnDiskFilePointer();
    }

    @Override
    public long getEstimatedOnDiskBytesWritten()
    {
        return dataWriter.getEstimatedOnDiskBytesWritten();
    }

    @Override
    protected CompressionParams dataCompressionParams()
    {
        return dataParams(dataWriter, compression);
    }

    /**
     * @param dataWriter  the writer of the data file of an sstable
     * @param compression whether the sstable is compressed, i.e. has a compression info file
     * @return the compression parameters the data file is written with (the ones stored in its compression info
     * file), or {@link CompressionParams#noCompression()} if it is not compressed
     * @throws IllegalStateException if the sstable is compressed but its data file is not written by a
     *                               {@link CompressedSequentialWriter}
     */
    protected static CompressionParams dataParams(SequentialWriter dataWriter, boolean compression)
    {
        if (!compression)
            return CompressionParams.noCompression();
        checkState(dataWriter instanceof CompressedSequentialWriter,
                   "The data file of a compressed sstable must be written by a CompressedSequentialWriter, not by %s",
                   dataWriter.getClass().getName());
        return ((CompressedSequentialWriter) dataWriter).parameters();
    }

    protected FileHandle openDataFile(long lengthOverride, StatsMetadata statsMetadata)
    {
        int dataBufferSize = ioOptions.diskOptimizationStrategy.bufferSize(statsMetadata.estimatedPartitionSize.percentile(ioOptions.diskOptimizationEstimatePercentile));

        FileHandle dataFile;
        CompressionMetadata compressionMetadata = null;
        if (compression)
            compressionMetadata = ((CompressedSequentialWriter) dataWriter).open(lengthOverride);

        try
        {
            FileHandle.Builder builder = dataFileBuilder.mmapped(ioOptions.defaultDiskAccessMode)
                                                        .withMmappedRegionsCache(mmappedRegionsCache)
                                                        .withChunkCache(chunkCache)
                                                        .bufferSize(dataBufferSize)
                                                        .withCrcCheckChance(crcCheckChanceSupplier);
            
            if (compressionMetadata != null)
                builder.withCompressionMetadata(compressionMetadata);

            builder.withLengthOverride(lengthOverride);
            dataFile = builder.complete();
        }
        finally
        {
            if (compressionMetadata != null)
            {
                try
                {
                    compressionMetadata.close();
                }
                catch (Exception e)
                {
                    // ignore
                }
            }
        }

        try
        {
            if (chunkCache != null)
            {
                if (lastEarlyOpenLength != 0 && dataFile.dataLength() > lastEarlyOpenLength)
                    dataFile.rebuffererFactory().invalidateIfCached(lastEarlyOpenLength);
            }
            lastEarlyOpenLength = dataFile.dataLength();
        }
        catch (RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, dataFile);
            throw ex;
        }

        return dataFile;
    }

    private void guardPartitionThreshold(Threshold guardrail, DecoratedKey key, long size)
    {
        if (isInternalKeyspace)
            return;

        if (guardrail.triggersOn(size, null))
        {
            String message = String.format("%s.%s:%s on sstable %s",
                                           metadata.keyspace,
                                           metadata.name,
                                           metadata().partitionKeyType.getString(key.getKey()),
                                           getFilename());
            guardrail.guard(size, message, true, null);
        }
    }

    private void guardCollectionSize(DecoratedKey partitionKey, Row row)
    {
        if (isInternalKeyspace)
            return;
        
        if (!Guardrails.collectionSize.enabled() && !Guardrails.itemsPerCollection.enabled())
            return;

        if (row.isEmpty() || SchemaConstants.isSystemKeyspace(metadata.keyspace))
            return;

        for (ColumnMetadata column : row.columns())
        {
            if (!column.type.isCollection() || !column.type.isMultiCell())
                continue;

            ComplexColumnData cells = row.getComplexColumnData(column);
            if (cells == null)
                continue;

            ComplexColumnData liveCells = cells.purge(DeletionPurger.PURGE_ALL, FBUtilities.nowInSeconds());
            if (liveCells == null)
                continue;

            int cellsSize = liveCells.dataSize();
            int cellsCount = liveCells.cellsCount();

            if (!Guardrails.collectionSize.triggersOn(cellsSize, null) &&
                !Guardrails.itemsPerCollection.triggersOn(cellsCount, null))
                continue;

            String msg = String.format("%s in table %s",
                                       column.name.toString(),
                                       metadata);
            Guardrails.collectionSize.guard(cellsSize, msg, false, null);
            Guardrails.itemsPerCollection.guard(cellsCount, msg, false, null);
        }
    }

    protected void invalidateCacheAtPreviousBoundary(FileHandle dfile, long newBoundary)
    {
        if (lastEarlyOpenLength != 0 && newBoundary > lastEarlyOpenLength)
            dfile.rebuffererFactory().invalidateIfCached(lastEarlyOpenLength);

        lastEarlyOpenLength = newBoundary;
    }

    protected static abstract class AbstractIndexWriter extends AbstractTransactional implements Transactional
    {
        protected final Descriptor descriptor;
        protected final TableMetadataRef metadata;
        protected final Set<Component> components;

        protected final IFilter bf;

        protected AbstractIndexWriter(Builder<?, ?, ?, ?> b)
        {
            this.descriptor = b.descriptor;
            this.metadata = b.getTableMetadataRef();
            this.components = b.getComponents();

            bf = FilterFactory.getFilterForWrite(b.getKeyCount(), b.getTableMetadataRef().getLocal().params.bloomFilterFpChance, b.getOperationType());
        }

        protected void flushBf()
        {
            if (components.contains(Components.FILTER))
            {
                try
                {
                    FilterComponent.save(bf, descriptor, true);
                }
                catch (IOException ex)
                {
                    throw new FSWriteError(ex, descriptor.fileFor(Components.FILTER));
                }
            }
        }

        public abstract void mark();

        public abstract void resetAndTruncate();

        protected void doPrepare()
        {
            flushBf();
        }

        @Override
        protected Throwable doPostCleanup(Throwable accumulate)
        {
            accumulate = bf.close(accumulate);
            return accumulate;
        }

        public IFilter getFilterCopy()
        {
            return bf.sharedCopy();
        }
    }

    public abstract static class Builder<P extends SortedTablePartitionWriter,
                                        I extends AbstractIndexWriter,
                                        W extends SortedTableWriter<P, I>,
                                        B extends Builder<P, I, W, B>> extends SSTableWriter.Builder<W, B>
    {

        public Builder(Descriptor descriptor)
        {
            super(descriptor);
        }

        @Override
        public B addDefaultComponents(Collection<Index.Group> indexGroups)
        {
            super.addDefaultComponents(indexGroups);

            if (FilterComponent.shouldUseBloomFilter(getTableMetadataRef().getLocal().params.bloomFilterFpChance))
            {
                addComponents(ImmutableSet.of(SSTableFormat.Components.FILTER));
            }

            return (B) this;
        }

        protected abstract OperationType getOperationType();

        protected abstract SequentialWriter openDataWriter();

        protected abstract I openIndexWriter(SequentialWriter dataWriter);

        protected abstract P openPartitionWriter(SequentialWriter dataWriter, I indexWriter);
    }
}
