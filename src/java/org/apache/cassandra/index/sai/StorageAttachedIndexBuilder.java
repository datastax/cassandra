/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.cassandra.index.sai;

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import com.google.common.collect.Maps;

import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.TimeUUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.index.SecondaryIndexBuilder;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.ComponentsBuildId;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.OnDiskFormat;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableIdentityIterator;
import org.apache.cassandra.io.sstable.SSTableWatcher;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.CountDownLatch;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;

/**
 * Multiple storage-attached indexes can start building concurrently. We need to make sure:
 * 1. Per-SSTable index files are built only once
 *      a. Per-SSTable index files already built, do nothing
 *      b. Per-SSTable index files are currently building, we need to wait until it's built in order to consider index built.
 * 2. Per-column index files are built for each column index
 */
public class StorageAttachedIndexBuilder extends SecondaryIndexBuilder
{
    protected static final Logger logger = LoggerFactory.getLogger(StorageAttachedIndexBuilder.class);

    // make sure only one builder can write to per sstable files when multiple storage-attached indexes are created simultaneously.
    private static final Map<SSTableReader, CountDownLatch> inProgress = Maps.newConcurrentMap();

    private final StorageAttachedIndexGroup group;
    private final TableMetadata metadata;
    private final Tracker tracker;
    private final TimeUUID compactionId = nextTimeUUID();
    private final boolean isFullRebuild;
    private final boolean isInitialBuild;

    private final SortedMap<SSTableReader, Set<StorageAttachedIndex>> sstables;

    private long bytesProcessed = 0;
    private final long totalSizeInBytes;

    StorageAttachedIndexBuilder(StorageAttachedIndexGroup group, SortedMap<SSTableReader, Set<StorageAttachedIndex>> sstables, boolean isFullRebuild, boolean isInitialBuild)
    {
        this.group = group;
        this.metadata = group.metadata();
        this.sstables = sstables;
        this.tracker = group.table().getTracker();
        this.isFullRebuild = isFullRebuild;
        this.isInitialBuild = isInitialBuild;
        this.totalSizeInBytes = sstables.keySet().stream().mapToLong(SSTableReader::uncompressedLength).sum();
    }

    @Override
    public void build()
    {
        logger.debug(logMessage(String.format("Starting %s %s index build...",
                                              isInitialBuild ? "initial" : "non-initial",
                                              isFullRebuild ? "full" : "partial")));

        for (Map.Entry<SSTableReader, Set<StorageAttachedIndex>> e : sstables.entrySet())
        {
            SSTableReader sstable = e.getKey();
            Set<StorageAttachedIndex> indexes = e.getValue();

            Set<StorageAttachedIndex> existing = validateIndexes(indexes, sstable.descriptor);
            if (existing.isEmpty())
            {
                logger.debug(logMessage("{} dropped during index build"), indexes);
                continue;
            }

            if (indexSSTable(sstable, existing))
                return;
        }
    }

    private String logMessage(String message)
    {
        return String.format("[%s.%s.*] %s", metadata.keyspace, metadata.name, message);
    }

    /**
     * @return true if index build should be stopped
     */
    private boolean indexSSTable(SSTableReader sstable, Set<StorageAttachedIndex> indexes)
    {
        logger.debug(logMessage("Starting index build on {}"), sstable.descriptor);
        long startTimeNanos = Clock.Global.nanoTime();

        CountDownLatch perSSTableFileLock = null;
        StorageAttachedIndexWriter indexWriter = null;

        Ref<? extends SSTableReader> ref = sstable.tryRef();
        if (ref == null)
        {
            logger.warn(logMessage("Couldn't acquire reference to the SSTable {}. It may have been removed."), sstable.descriptor);
            return false;
        }

        SSTableWatcher.instance.onIndexBuild(sstable, indexes);

        IndexDescriptor indexDescriptor = group.descriptorFor(sstable);

        Set<Component> replacedComponents = new HashSet<>();

        try (RandomAccessReader dataFile = sstable.openDataReaderForScan();
             LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.INDEX_BUILD, sstable))
        {
            // The other indexes of the SSTable use its complete per-SSTable components, so only a rebuild of all the
            // indexes rewrites them; any other build reuses them, and must number the rows as they do.
            IndexComponents.ForRead perSSTableComponents = indexDescriptor.perSSTableComponents();
            boolean complete = perSSTableComponents.isComplete();
            boolean rebuildsAllIndexes = isFullRebuild && indexes.containsAll(group.getIndexes());
            perSSTableFileLock = shouldWritePerSSTableFiles(sstable, indexDescriptor, rebuildsAllIndexes, replacedComponents);
            // If we were unable to get the per-SSTable file lock it means that the
            // per-SSTable components are already being built so we only want to
            // build the per-index components
            boolean perIndexComponentsOnly = perSSTableFileLock == null;
            for (StorageAttachedIndex index : indexes)
                prepareForRebuild(indexDescriptor.perIndexComponents(index.getIndexContext()), replacedComponents);

            boolean reuses = perIndexComponentsOnly && complete;
            try (PrimaryKeyMap.Factory reusedKeysFactory = reuses ? primaryKeyMapFactory(sstable, perSSTableComponents) : null;
                 PrimaryKeyMap reusedKeys = reuses ? reusedKeysFactory.newPerSSTablePrimaryKeyMap() : null)
            {
                long keyCount = SSTableReader.getApproximateKeyCount(Set.of(sstable));
                indexWriter = new StorageAttachedIndexWriter(indexDescriptor, metadata, indexes, txn, keyCount, perIndexComponentsOnly, group.table().metric);
                indexWriter.begin();

                indexPartitions(sstable, dataFile, indexWriter, indexDescriptor, false, reusedKeys);

                if (reuses && reusedKeys.count() != indexWriter.rowCount())
                    throw new IllegalStateException(String.format("The per-SSTable components of %s have %d rows, but the index " +
                                                                  "build numbered %d rows. Rebuild all the indexes of the table " +
                                                                  "with nodetool rebuild_index.",
                                                                  sstable.descriptor, reusedKeys.count(), indexWriter.rowCount()));
            }

            completeSSTable(txn, indexWriter, indexDescriptor, sstable, indexes, perSSTableFileLock, replacedComponents);

            long timeTaken = Clock.Global.nanoTime() - startTimeNanos;
            group.table().metric.updateStorageAttachedIndexBuildTime(timeTaken);
            logger.trace("Completed indexing sstable {} in {} seconds", sstable.descriptor, TimeUnit.NANOSECONDS.toSeconds(timeTaken));

            return false;
        }
        catch (Throwable t)
        {
            if (indexWriter != null)
            {
                indexWriter.abort(t, true);
            }

            if (t instanceof InterruptedException)
            {
                logger.warn(logMessage("Interrupted while building indexes {} on SSTable {}"), indexes, sstable.descriptor);
                Thread.currentThread().interrupt();
                return true;
            }
            else if (t instanceof CompactionInterruptedException)
            {
                //TODO Shouldn't do this if the stop was interrupted by a truncate
                if (isInitialBuild)
                {
                    logger.error(logMessage("Stop requested while building initial indexes {} on SSTable {}. {}"), indexes, sstable.descriptor, t.getMessage());
                    throw Throwables.unchecked(t);
                }
                else
                {
                    logger.info(logMessage("Stop requested while building indexes {} on SSTable {}. {}"), indexes, sstable.descriptor, t.getMessage());
                    // Once the index writer is created, aborting it above already rethrows the stop. This makes the
                    // build fail consistently when the stop happens earlier.
                    if (CassandraRelevantProperties.SAI_INDEX_BUILD_FAIL_ON_STOP.getBoolean())
                        throw Throwables.unchecked(t);
                    return true;
                }
            }
            else
            {
                logger.error(logMessage("Unable to build indexes {} on SSTable {}. Cause: {}."), indexes, sstable, t.getMessage());
                throw Throwables.unchecked(t);
            }
        }
        finally
        {
            ref.release();
            // release current lock in case of error
            if (perSSTableFileLock != null)
            {
                inProgress.remove(sstable);
                perSSTableFileLock.decrement();
            }
        }
    }

    /**
     * Gives the rows of the SSTable to the index writer.
     *
     * @param numberEmptyStaticRows whether to give a row id to the empty static rows, as index builds of earlier versions
     * did, to match the per-SSTable components they wrote
     * @param reusedKeys the primary key map of the per-SSTable components that the build reuses, if any: whether they
     * number the empty static rows is found at the first one, where both numberings still agree
     */
    private void indexPartitions(SSTableReader sstable,
                                 RandomAccessReader dataFile,
                                 StorageAttachedIndexWriter indexWriter,
                                 IndexDescriptor indexDescriptor,
                                 boolean numberEmptyStaticRows,
                                 @Nullable PrimaryKeyMap reusedKeys) throws IOException
    {
        // null until found
        Boolean numbersEmptyStaticRows = numberEmptyStaticRows || reusedKeys == null ? numberEmptyStaticRows : null;
        boolean rowAware = reusedKeys != null
                           && indexDescriptor.perSSTableComponents().onDiskFormat().indexFeatureSet().isRowAware();
        long previousBytesRead = 0;

        // The key reader already knows the data position of each partition. Looking it up with
        // sstable#getPosition would read the key of partitions without a row index entry (BTI) from the
        // data file through the chunk cache, which a scan must not populate.
        try (KeyReader keys = sstable.keyReader())
        {
            while (!keys.isExhausted())
            {
                if (isStopRequested())
                {
                    logger.debug(indexDescriptor.logMessage("Index build has been stopped. Reason: {}"), trigger());
                    throw new CompactionInterruptedException(getProgress(), trigger());
                }

                DecoratedKey key = sstable.decorateKey(keys.key());
                long position = keys.dataPosition();

                indexWriter.startPartition(key, position, position);

                dataFile.seek(position);
                ByteBufferUtil.readWithShortLength(dataFile); // key

                try (SSTableIdentityIterator partition = SSTableIdentityIterator.create(sstable, dataFile, key))
                {
                    long firstRowId = indexWriter.rowCount();
                    boolean emptyStaticRow = metadata.hasStaticColumns() && partition.staticRow().isEmpty();

                    // if the row has statics attached, it has to be indexed separately
                    // an empty static row isn't a row: it must not take a row id, as it doesn't take one in a flush
                    // or a compaction, which may have written the row ids this build has to match
                    if (metadata.hasStaticColumns() && !emptyStaticRow)
                        indexWriter.staticRow(partition.staticRow());

                    // on row-aware versions, the reused components have the key of the static row at its row id
                    if (emptyStaticRow && numbersEmptyStaticRows == null && rowAware)
                    {
                        boolean staticKey = firstRowId < reusedKeys.count()
                                            && isStaticKeyOf(reusedKeys.primaryKeyFromRowId(firstRowId), key);
                        numbersEmptyStaticRows = foundNumbering(sstable, staticKey);
                    }
                    if (emptyStaticRow && Boolean.TRUE.equals(numbersEmptyStaticRows))
                        indexWriter.emptyStaticRow(partition.staticRow());

                    while (partition.hasNext())
                        indexWriter.nextUnfilteredCluster(partition.next());

                    // on AA, whose keys have no clustering, they have one more row id for the partition than it has rows
                    // (the order of the row ids of a partition doesn't matter there)
                    if (emptyStaticRow && numbersEmptyStaticRows == null)
                    {
                        long rowIds = 0;
                        while (firstRowId + rowIds < reusedKeys.count()
                               && reusedKeys.primaryKeyFromRowId(firstRowId + rowIds).partitionKey().equals(key))
                            rowIds++;
                        numbersEmptyStaticRows = foundNumbering(sstable, rowIds == indexWriter.rowCount() - firstRowId + 1);
                        if (numbersEmptyStaticRows)
                            indexWriter.emptyStaticRow(partition.staticRow());
                    }
                }
                bytesProcessed += position - previousBytesRead;
                previousBytesRead = position;

                keys.advance();
            }
        }
    }

    private PrimaryKeyMap.Factory primaryKeyMapFactory(SSTableReader sstable, IndexComponents.ForRead components) throws IOException
    {
        OnDiskFormat format = components.onDiskFormat();
        return format.newPrimaryKeyMapFactory(components, format.newPrimaryKeyFactory(metadata.comparator), sstable);
    }

    private static boolean isStaticKeyOf(PrimaryKey reusedKey, DecoratedKey key)
    {
        return reusedKey.partitionKey().equals(key) && !reusedKey.hasClustering();
    }

    private boolean foundNumbering(SSTableReader sstable, boolean numbersEmptyStaticRows)
    {
        if (numbersEmptyStaticRows)
            logger.info(logMessage("The per-SSTable components of {} were written by an index build of an earlier version, " +
                                   "which gave a row id to the empty static rows. Building with the same row ids."),
                        sstable.descriptor);
        return numbersEmptyStaticRows;
    }

    @Override
    public OperationProgress getProgress()
    {
        return new OperationProgress(metadata,
                                     OperationType.INDEX_BUILD,
                                     bytesProcessed,
                                     totalSizeInBytes,
                                     compactionId,
                                     sstables.keySet());
    }

    /**
     * if the per sstable index files are already created, not need to write it again, unless it's a full rebuild of all
     * the indexes.
     * if not created, try to acquire a lock, so only one builder will generate per sstable index files
     */
    private CountDownLatch shouldWritePerSSTableFiles(SSTableReader sstable,
                                                      IndexDescriptor indexDescriptor,
                                                      boolean rebuildsAllIndexes,
                                                      Set<Component> replacedComponents)
    {
        // if per-table files are incomplete, or checksum failed during a full rebuild of all the indexes
        if (!indexDescriptor.perSSTableComponents().isComplete() || rebuildsAllIndexes)
        {
            CountDownLatch latch = CountDownLatch.newCountDownLatch(1);
            if (inProgress.putIfAbsent(sstable, latch) == null)
            {
                prepareForRebuild(indexDescriptor.perSSTableComponents(), replacedComponents);
                return latch;
            }
        }
        return null;
    }

    private static void prepareForRebuild(IndexComponents.ForRead components, Set<Component> replacedComponents)
    {
        // The current components are "replaced" (by "other" components) if the build create different components than
        // the existing ones. This will happen in the following cases:
        // 1. if we use immutable components, that's the point of immutable components.
        // 2. when we do not use immutable components, the rebuild components will always be for the current version and
        // for generation 0, so if the current components are not for that specific built, then we won't be rebuilding
        // the exact same components, and we're "replacing", not "overwriting" ()
        //   a) the old components are from an older version: a new build will alawys be for `Version.current()` and
        //     so will create new files in that case (Note that "normally" we should not have non-0 generation in the
        //     first place if immutable components are not used, but we handle this case to better support "downgrades"
        //     where immutable components was enabled, but then disabled for some reason. If that happens, we still
        //     want to ensure a new build removes the old files both from disk (happens below) and from the sstable TOC
        //     (which is what `replacedComponents` is about)).
        boolean useImmutableComponentFiles = components.version().useImmutableComponentFiles(components.descriptor().ksname);
        if (useImmutableComponentFiles || !components.buildId().equals(ComponentsBuildId.forNewSSTable(components.version())))
            replacedComponents.addAll(components.allAsCustomComponents());

        if (!useImmutableComponentFiles)
            components.forWrite().forceDeleteAllComponents();
    }

    /**
     * Completes the index build for an SSTable and registers the built components in its TOC.
     *
     * <p>The supplied {@code indexDescriptor} must be the descriptor used to create {@code indexWriter}. Looking up the
     * descriptor through the group at this point is unsafe because concurrent unloading can evict the cached descriptor;
     * rebuilding it from the SSTable TOC would skip the components produced by this build.</p>
     *
     * <p>If {@code latch} is non-null, this builder owns the per-SSTable component build and releases waiting builders.
     * Otherwise, this builder waits for an owner, if any, before publishing its per-index components.</p>
     */
    private void completeSSTable(LifecycleTransaction txn,
                                 StorageAttachedIndexWriter indexWriter,
                                 IndexDescriptor indexDescriptor,
                                 SSTableReader sstable,
                                 Set<StorageAttachedIndex> indexes,
                                 CountDownLatch latch,
                                 Set<Component> replacedComponents) throws InterruptedException
    {
        indexWriter.complete(sstable);

        if (latch != null)
        {
            // current builder owns the lock
            latch.decrement();
        }
        else
        {
            /*
             * When there is no lock, it means the per sstable index files are already created, just proceed to finish.
             * When there is a lock held by another builder, wait for it to finish before finishing marking current index built.
             */
            latch = inProgress.get(sstable);
            if (latch != null)
                latch.await();
        }

        Set<StorageAttachedIndex> existing = validateIndexes(indexes, sstable.descriptor);
        if (existing.isEmpty())
        {
            logger.debug(logMessage("{} dropped during index build"), indexes);
            return;
        }

        // Register components from the descriptor that owns the writers. The context cache may have been
        // evicted before this point, and a reader lookup would reconstruct a descriptor from the pre-build TOC.
        sstable.registerComponents(group.activeComponents(indexDescriptor), tracker);
        if (!replacedComponents.isEmpty())
            sstable.unregisterComponents(replacedComponents, tracker);

        /**
         * During memtable flush, it completes the transaction first which opens the flushed sstable,
         * and then notify the new sstable to SAI. Here we should do the same.
         */
        txn.trackNewAttachedIndexFiles(sstable);
        // there is nothing to commit. Close() effectively abort the transaction.
        txn.close();

        Set<StorageAttachedIndex> incomplete = group.onSSTableChanged(Collections.emptyList(), Collections.singleton(sstable), existing, false);
        if (!incomplete.isEmpty())
        {
            // If this occurs during an initial index build, there is only one index in play, and
            // throwing here to terminate makes sense. (This allows the initialization task to fail
            // correctly and be marked as failed by the SIM.) In other cases, such as rebuilding a
            // set of indexes for a new added/streamed SSTables, we terminate pessimistically. In
            // other words, we abort the SSTable index write across all column indexes and mark
            // then non-queryable until a restart or other incremental rebuild occurs.
            throw new RuntimeException(logMessage("Failed to update views on column indexes " + incomplete + " on indexes " + indexes + "."));
        }
    }

    /**
     *  In case of full rebuild, stop the index build if any index is dropped.
     *  Otherwise, skip dropped indexes to avoid exception during repair/streaming.
     */
    private Set<StorageAttachedIndex> validateIndexes(Set<StorageAttachedIndex> indexes, Descriptor descriptor)
    {
        Set<StorageAttachedIndex> existing = new HashSet<>();
        Set<StorageAttachedIndex> dropped = new HashSet<>();

        for (StorageAttachedIndex index : indexes)
        {
            if (group.containsIndex(index))
                existing.add(index);
            else
                dropped.add(index);
        }

        if (!dropped.isEmpty())
        {
            String droppedIndexes = dropped.stream().map(sai -> sai.getIndexContext().getIndexName()).collect(Collectors.toList()).toString();
            if (isFullRebuild)
                throw new RuntimeException(logMessage(String.format("%s are dropped, will stop index build.", droppedIndexes)));
            else
                logger.debug(logMessage("Skip building dropped index {} on sstable {}"), droppedIndexes, descriptor.baseFileUri());
        }

        return existing;
    }
}
