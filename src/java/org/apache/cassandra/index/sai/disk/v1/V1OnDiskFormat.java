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

package org.apache.cassandra.index.sai.disk.v1;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.EnumSet;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.codahale.metrics.Gauge;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.EmptyIndex;
import org.apache.cassandra.index.sai.disk.PerIndexWriter;
import org.apache.cassandra.index.sai.disk.PerSSTableWriter;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.SearchableIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.format.OnDiskFormat;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.memory.RowMapping;
import org.apache.cassandra.index.sai.metrics.AbstractMetrics;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;

import static org.apache.cassandra.utils.FBUtilities.prettyPrintMemory;

/**
 * The original SAI OnDiskFormat, found in DSE.  Because it has a simple token -> offsets map, queries
 * against "wide partitions" are slow in proportion to the partition size, since we have to read
 * the whole partition and post-filter the rows
 */
public class V1OnDiskFormat implements OnDiskFormat
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private static final Set<IndexComponentType> PER_SSTABLE_COMPONENTS = EnumSet.of(IndexComponentType.GROUP_COMPLETION_MARKER,
                                                                                     IndexComponentType.GROUP_META,
                                                                                     IndexComponentType.TOKEN_VALUES,
                                                                                     IndexComponentType.OFFSETS_VALUES);

    private static final Set<IndexComponentType> LITERAL_COMPONENTS = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                                                                                 IndexComponentType.META,
                                                                                 IndexComponentType.TERMS_DATA,
                                                                                 IndexComponentType.POSTING_LISTS);

    public static final Set<IndexComponentType> NUMERIC_COMPONENTS = EnumSet.of(IndexComponentType.COLUMN_COMPLETION_MARKER,
                                                                                IndexComponentType.META,
                                                                                IndexComponentType.KD_TREE,
                                                                                IndexComponentType.KD_TREE_POSTING_LISTS);

    /**
     * Global limit on heap consumed by all index segment building that occurs outside the context of Memtable flush.
     *
     * Note that to avoid flushing extremely small index segments, a segment is only flushed when
     * both the global size of all building segments has breached the limit and the size of the
     * segment in question reaches (segment_write_buffer_size / # currently building column indexes).
     *
     * ex. If there is only one column index building, it can buffer up to segment_write_buffer_size.
     *
     * ex. If there is one column index building per table across 8 compactors, each index will be
     *     eligible to flush once it reaches (segment_write_buffer_size / 8) MBs.
     */
    public static final long SEGMENT_BUILD_MEMORY_LIMIT = 1024L * 1024L * DatabaseDescriptor.getSAISegmentWriteBufferSpace();

    public static final NamedMemoryLimiter SEGMENT_BUILD_MEMORY_LIMITER =
    new NamedMemoryLimiter(SEGMENT_BUILD_MEMORY_LIMIT, "SSTable-attached Index Segment Builder");

    static
    {
        logger.debug("Segment build memory limit set to {} bytes", prettyPrintMemory(SEGMENT_BUILD_MEMORY_LIMIT));

        CassandraMetricsRegistry.MetricName bufferSpaceUsed = DefaultNameFactory.createMetricName(AbstractMetrics.TYPE, "SegmentBufferSpaceUsedBytes", null);
        CassandraMetricsRegistry.Metrics.register(bufferSpaceUsed, (Gauge<Long>) SEGMENT_BUILD_MEMORY_LIMITER::currentBytesUsed);

        CassandraMetricsRegistry.MetricName bufferSpaceLimit = DefaultNameFactory.createMetricName(AbstractMetrics.TYPE, "SegmentBufferSpaceLimitBytes", null);
        CassandraMetricsRegistry.Metrics.register(bufferSpaceLimit, (Gauge<Long>) () -> SEGMENT_BUILD_MEMORY_LIMIT);

        // Note: The active builder count starts at 1 to avoid dividing by zero.
        CassandraMetricsRegistry.MetricName buildsInProgress = DefaultNameFactory.createMetricName(AbstractMetrics.TYPE, "ColumnIndexBuildsInProgress", null);
        CassandraMetricsRegistry.Metrics.register(buildsInProgress, (Gauge<Long>) () -> SegmentBuilder.ACTIVE_BUILDER_COUNT.get() - 1);
    }

    public static final V1OnDiskFormat instance = new V1OnDiskFormat();

    private static final IndexFeatureSet v1IndexFeatureSet = new IndexFeatureSet()
    {
        @Override
        public boolean isRowAware()
        {
            return false;
        }

        @Override
        public boolean hasTermsHistogram()
        {
            return false;
        }
    };

    protected V1OnDiskFormat()
    {}

    @Override
    public IndexFeatureSet indexFeatureSet()
    {
        return v1IndexFeatureSet;
    }

    @Override
    public PrimaryKey.Factory newPrimaryKeyFactory(ClusteringComparator comparator)
    {
        return new PartitionAwarePrimaryKeyFactory();
    }

    @Override
    public PrimaryKeyMap.Factory newPrimaryKeyMapFactory(IndexComponents.ForRead perSSTableComponents, PrimaryKey.Factory primaryKeyFactory, SSTableReader sstable) throws IOException
    {
        return new PartitionAwarePrimaryKeyMap.PartitionAwarePrimaryKeyMapFactory(perSSTableComponents, sstable, primaryKeyFactory);
    }

    @Override
    public SearchableIndex newSearchableIndex(SSTableContext sstableContext, IndexComponents.ForRead perIndexComponents)
    {
        return perIndexComponents.isEmpty()
               ? new EmptyIndex()
               : new V1SearchableIndex(sstableContext, perIndexComponents);
    }

    @Override
    public IndexSearcher newIndexSearcher(SSTableContext sstableContext,
                                          IndexContext indexContext,
                                          PerIndexFiles indexFiles,
                                          SegmentMetadata segmentMetadata) throws IOException
    {
        if (indexContext.isLiteral())
            // We filter because the CA format wrote maps according to a different order than their abstract type.
            return new InvertedIndexSearcher(sstableContext, indexFiles, segmentMetadata, indexContext, Version.AA, true);
        return new KDTreeIndexSearcher(sstableContext.primaryKeyMapFactory(), indexFiles, segmentMetadata, indexContext);
    }

    @Override
    public PerSSTableWriter newPerSSTableWriter(IndexDescriptor indexDescriptor) throws IOException
    {
        return new V1SSTableComponentsWriter(indexDescriptor.newPerSSTableComponentsForWrite());
    }

    @Override
    public PerIndexWriter newPerIndexWriter(StorageAttachedIndex index,
                                            IndexDescriptor indexDescriptor,
                                            LifecycleNewTracker tracker,
                                            RowMapping rowMapping,
                                            long keyCount)
    {
        IndexContext context = index.getIndexContext();
        IndexComponents.ForWrite perIndexComponents = indexDescriptor.newPerIndexComponentsForWrite(context);
        MemtableIndex memtableIndex = tracker.opType() == OperationType.FLUSH ? context.getPendingMemtableIndex(tracker) : null;
        // Build the index from the SSTable's rows instead of writing the memtable index if this isn't a flush, the
        // initial build hasn't started yet, or the components are written in another version than the memtable
        // index's. A memtable index keeps the version of its memtable, while the components take the table's version
        // when the flush starts, which differs if the version selected for the keyspace changed at runtime in between.
        // A memtable index written into components of another version can miss rows, such as an analyzed index across
        // version ec. A flush without a memtable index has nothing to write.
        if (tracker.opType() != OperationType.FLUSH
            || !index.canFlushFromMemtableIndex()
            || (memtableIndex != null && !perIndexComponents.version().equals(memtableIndex.version())))
        {
            NamedMemoryLimiter limiter = SEGMENT_BUILD_MEMORY_LIMITER;
            logger.debug(index.getIndexContext().logMessage("Starting a compaction index build. Global segment memory usage: {}"),
                         prettyPrintMemory(limiter.currentBytesUsed()));

            return new SSTableIndexWriter(perIndexComponents, limiter, index.isDropped(), index.isUnloaded(), keyCount);
        }

        return new MemtableIndexWriter(memtableIndex,
                                       perIndexComponents,
                                       memtableIndex == null ? context.keyFactory() : memtableIndex.keyFactory(),
                                       rowMapping);
    }

    protected Version getExpectedEarliestVersion(IndexComponent.ForRead component)
    {
        Version earliest = Version.EARLIEST;
        if (isVectorDataComponent(component.parent().context(), component.componentType()))
        {
            Version version = component.parent().version();
            if (!version.onOrAfter(Version.VECTOR_EARLIEST))
                throw new IllegalStateException("Component version " + version + " is not compatible with vector index");
            earliest = Version.VECTOR_EARLIEST;
        }
        return earliest;
    }

    @Override
    public void validateIndexComponent(IndexComponent.ForRead component, boolean checksum)
    {
        if (component.isCompletionMarker())
            return;

        // We do not validate vector components until V7, so we skip for earlier versions
        IndexContext context = component.parent().context();
        if (isVectorDataComponent(context, component.componentType()))
            return;

        // The checksum DSE 6.8 writes in a TermsData footer skips some multi-byte writes of its trie writer, so it is
        // not always the CRC32 of the file (test/data/dse-compat/README.md). DSE 6.8 never checks it, and its files
        // can't be told apart from those written here at that version
        boolean validatesChecksum = checksum && !(component.componentType() == IndexComponentType.TERMS_DATA
                                                  && component.parent().version() == Version.AA);

        Version earliest = getExpectedEarliestVersion(component);
        try (IndexInput input = component.openInput())
        {
            if (validatesChecksum)
                validateChecksum(component, input, earliest);
            else
                SAICodecUtils.validate(input, earliest);
        }
        catch (Exception e)
        {
            logger.warn(component.parent().logMessage("{} failed for index component {} on SSTable {}"),
                        (validatesChecksum ? "Checksum validation" : "Validation"),
                        component,
                        component.parent().descriptor(),
                        e);

            if (e instanceof IOException)
                throw new UncheckedIOException((IOException) e);
            if (e.getCause() instanceof IOException)
                throw new UncheckedIOException((IOException) e.getCause());
            throw Throwables.unchecked(e);
        }
    }

    /**
     * Checks the checksum of {@code input}, the file of {@code component}. Without segment compaction
     * ({@code enable_segment_compaction: false}) DSE 6.8 appends each segment of a per-index component to its file with
     * a header and a footer whose checksum covers that segment only: an {@code aa} per-index component other than the
     * metadata whose whole file fails the check is accepted when the metadata passes its own check, the slices its
     * segments have in it cover the file, one after the other, and each passes its own check. A failure of a slice
     * carries that of the whole file as suppressed.
     */
    private static void validateChecksum(IndexComponent.ForRead component, IndexInput input, Version earliest)
    throws IOException
    {
        try
        {
            SAICodecUtils.validateChecksum(input, earliest);
        }
        catch (CorruptIndexException wholeFile)
        {
            IndexComponents.ForRead parent = component.parent();
            if (parent.version() != Version.AA || !parent.isPerIndexGroup()
                || component.componentType() == parent.metadataComponent() || !parent.has(parent.metadataComponent()))
                throw wholeFile;
            boolean covered;
            try
            {
                covered = segmentsCover(component, input, earliest);
            }
            catch (IOException | RuntimeException e)
            {
                e.addSuppressed(wholeFile);
                throw e;
            }
            if (!covered)
                throw wholeFile;
        }
    }

    /**
     * Whether the slices of the segments of {@code component} in the metadata of its index cover {@code input}, one
     * after the other, each passing its own check; the metadata is parsed once its checksum is checked.
     */
    private static boolean segmentsCover(IndexComponent.ForRead component, IndexInput input, Version earliest)
    throws IOException
    {
        IndexComponents.ForRead parent = component.parent();
        try (IndexInput metadataInput = parent.get(parent.metadataComponent()).openInput())
        {
            SAICodecUtils.validateChecksum(metadataInput, earliest);
        }
        long covered = 0;
        MetadataSource metadata = MetadataSource.loadMetadata(parent);
        IndexComponentType type = component.componentType();
        for (SegmentMetadata segment : SegmentMetadata.loadWithoutFullResolutionBounds(metadata, parent.context()))
        {
            SegmentMetadata.ComponentMetadata slice = segment.componentMetadatas.getOptional(type);
            if (slice == null)
                continue;
            if (slice.offset != covered || slice.length > input.length() - covered)
                return false;
            IndexInput segmentInput = input.slice(component + " segment at " + slice.offset, slice.offset,
                                                  slice.length);
            segmentInput.seek(0);
            SAICodecUtils.validate(segmentInput, earliest);
            SAICodecUtils.validateChecksum(segmentInput, earliest);
            covered += slice.length;
        }
        return covered == input.length();
    }

    @Override
    public Set<IndexComponentType> perSSTableComponentTypes(boolean hasClustering)
    {
        return PER_SSTABLE_COMPONENTS;
    }

    @Override
    public Set<IndexComponentType> perIndexComponentTypes(AbstractType<?> validator)
    {
        if (TypeUtil.isLiteral(validator))
            return LITERAL_COMPONENTS;
        return NUMERIC_COMPONENTS;
    }

    @Override
    public int openFilesPerSSTable(boolean hasClustering)
    {
        return 2;
    }

    @Override
    public int openFilesPerIndex(IndexContext indexContext)
    {
        // For the V1 format there are always 2 open files per index:
        // - index (balanced tree or terms)
        // - auxiliary postings for the balanced tree and postings for the literal terms
        return 2;
    }

    @Override
    public ByteOrder byteOrderFor(IndexComponentType indexComponentType, IndexContext context)
    {
        return ByteOrder.BIG_ENDIAN;
    }

    @Override
    public ByteComparable encodeForTrie(ByteBuffer input, AbstractType<?> type)
    {
        return TypeUtil.isLiteral(type) ? v -> ByteSource.preencoded(input)
                                        : TypeUtil.asComparableBytes(input, type);
    }

    @Override
    public ByteBuffer decodeFromTrie(ByteComparable value, AbstractType<?> type)
    {
        return TypeUtil.isLiteral(type)
               ? ByteBuffer.wrap(ByteSourceInverse.readBytes(value.asComparableBytes(ByteComparable.Version.OSS41)))
               : TypeUtil.fromComparableBytes(value, type, ByteComparable.Version.OSS41);
    }

    /** vector data components (that did not have checksums before v3) */
    private boolean isVectorDataComponent(IndexContext context, IndexComponentType indexComponentType)
    {
        if (context == null || !context.isVector())
            return false;

        return indexComponentType == IndexComponentType.VECTOR ||
               indexComponentType == IndexComponentType.PQ ||
               indexComponentType == IndexComponentType.TERMS_DATA ||
               indexComponentType == IndexComponentType.POSTING_LISTS;
    }

    @Override
    public int jvectorFileFormatVersion()
    {
        throw new UnsupportedOperationException("JVector is not supported in V2OnDiskFormat");
    }
}
