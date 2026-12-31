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
package org.apache.cassandra.index.sai;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.metrics.IndexGroupMetrics;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.metrics.TableStateMetrics;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.SSTableWatcher;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.notifications.INotification;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.notifications.MemtableDiscardedNotification;
import org.apache.cassandra.notifications.MemtableRenewedNotification;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Throwables;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_TABLE_STATE_METRICS_ENABLED;

/**
 * Orchestrates building of storage-attached indices, and manages lifecycle of resources shared between them.
 */
@ThreadSafe
public class StorageAttachedIndexGroup implements Index.Group, INotificationConsumer
{
    private static final Logger logger = LoggerFactory.getLogger(StorageAttachedIndexGroup.class);

    public static final Index.Group.Key GROUP_KEY = new Index.Group.Key(StorageAttachedIndexGroup.class);

    private final TableQueryMetrics queryMetrics;
    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    private final Optional<TableStateMetrics> stateMetrics;
    private final IndexGroupMetrics groupMetrics;

    private final Set<StorageAttachedIndex> indices = ConcurrentHashMap.newKeySet();
    // removed from indices, but still to be told when a memtable is discarded, as their background work may read it
    private final Set<StorageAttachedIndex> stopping = ConcurrentHashMap.newKeySet();
    private final ColumnFamilyStore baseCfs;

    private final SSTableContextManager contextManager;

    // The SAI version of the table, which new memtables and writers use (see currentVersion)
    private volatile Version version;
    private final Object versionLock = new Object();
    // The version of each live memtable, decided when its first memtable index is created
    private final ConcurrentMap<Memtable, Version> memtableVersions = new ConcurrentHashMap<>();



    StorageAttachedIndexGroup(ColumnFamilyStore baseCfs)
    {
        this.baseCfs = baseCfs;
        this.queryMetrics = new TableQueryMetrics(baseCfs.metadata());
        this.stateMetrics = SAI_TABLE_STATE_METRICS_ENABLED.getBoolean()
                            ? Optional.of(new TableStateMetrics(baseCfs.metadata(), this))
                            : Optional.empty();
        this.groupMetrics = new IndexGroupMetrics(baseCfs.metadata(), this);
        this.contextManager = new SSTableContextManager(baseCfs.getTracker(), this::currentVersion);
        this.version = versionForNewSSTables(baseCfs);

        Tracker tracker = baseCfs.getTracker();
        tracker.subscribe(this);
    }

    @Nullable
    public static StorageAttachedIndexGroup getIndexGroup(ColumnFamilyStore cfs)
    {
        return (StorageAttachedIndexGroup) cfs.indexManager.getIndexGroup(GROUP_KEY);
    }

    @Override
    public Set<StorageAttachedIndex> getIndexes()
    {
        return ImmutableSet.copyOf(indices);
    }

    @Override
    public void addIndex(Index index)
    {
        assert index instanceof StorageAttachedIndex;
        indices.add((StorageAttachedIndex) index);
    }

    @Override
    public void removeIndex(Index index)
    {
        assert index instanceof StorageAttachedIndex;
        stopping.add((StorageAttachedIndex) index);
        boolean removed = indices.remove(index);
        assert removed : "Cannot remove non-existing index " + index;
        ((StorageAttachedIndex) index).getIndexContext().stopStreamingIndexes();
        stopping.remove(index);
        /*
         * per index files are dropped via {@link StorageAttachedIndex#getInvalidateTask()}
         */
        if (indices.isEmpty())
        {
            // We unregister the per-sstable components first, then we clear the context, which closes all the contexts
            // and unsure there is not more reference to it. When that's done, we can safely remove the component files
            // on disk. Note that we copy the contexts list because we're going to clear the manager, and we need to
            // make sure this does not clear the `contexts` collection below (since it exists to be used after the clear).
            Collection<SSTableContext> contexts = new ArrayList<>(contextManager.allContexts());
            contexts.forEach(context -> {
                var components = context.usedPerSSTableComponents();
                context.sstable.unregisterComponents(components.allAsCustomComponents(), baseCfs.getTracker());
            });

            contextManager.clear();

            contexts.forEach(context -> {
                SSTableWatcher.instance.onIndexDropped(baseCfs.metadata(), context.usedPerSSTableComponents().forWrite());
            });
        }
    }

    @Override
    public void invalidate()
    {
        // in case of dropping table, sstable contexts should already been removed by SSTableListChangedNotification.
        // in case of removing last index from group,  sstable contexts should already been removed by StorageAttachedIndexGroup#removeIndex
        queryMetrics.release();
        groupMetrics.release();
        stateMetrics.ifPresent(TableStateMetrics::release);
        baseCfs.getTracker().unsubscribe(this);
    }

    @Override
    public void unload()
    {
        baseCfs.getTracker().unsubscribe(this);

        contextManager.clear();
        queryMetrics.release();
        groupMetrics.release();
        stateMetrics.ifPresent(TableStateMetrics::release);
    }

    @Override
    public boolean supportsMultipleContains()
    {
        return true;
    }

    @Override
    public boolean supportsDisjunction()
    {
        return true;
    }

    @Override
    public boolean containsIndex(Index index)
    {
        return index instanceof StorageAttachedIndex && indices.contains(index);
    }

    @Override
    public Index.Indexer indexerFor(Predicate<Index> indexSelector,
                                    DecoratedKey key,
                                    RegularAndStaticColumns columns,
                                    long nowInSec,
                                    WriteContext ctx,
                                    IndexTransaction.Type transactionType,
                                    Memtable memtable)
    {
        final Set<Index.Indexer> indexers =
                indices.stream().filter(indexSelector)
                                .map(i -> i.indexerFor(key, columns, nowInSec, ctx, transactionType, memtable))
                                .filter(Objects::nonNull)
                                .collect(Collectors.toSet());

        return indexers.isEmpty() ? null : new StorageAttachedIndex.IndexerAdapter()
        {
            @Override
            public void finish()
            {
                forEach(Index.Indexer::finish);
            }

            @Override
            public void insertRow(Row row)
            {
                forEach(indexer -> indexer.insertRow(row));
            }

            @Override
            public void updateRow(Row oldRow, Row newRow)
            {
                forEach(indexer -> indexer.updateRow(oldRow, newRow));
            }

            @Override
            public void removeRow(Row row)
            {
                forEach(indexer -> indexer.removeRow(row));
            }

            @Override
            public void partitionDelete(DeletionTime deletionTime)
            {
                forEach(indexer -> indexer.partitionDelete(deletionTime));
            }

            @Override
            public void rangeTombstone(RangeTombstone tombstone)
            {
                forEach(indexer -> indexer.rangeTombstone(tombstone));
            }

            private void forEach(Consumer<Index.Indexer> action)
            {
                indexers.forEach(action::accept);
            }
        };
    }

    @Override
    public StorageAttachedIndexQueryPlan queryPlanFor(RowFilter rowFilter)
    {
        return StorageAttachedIndexQueryPlan.create(baseCfs, queryMetrics, indices, rowFilter);
    }

    @Override
    public SSTableFlushObserver getFlushObserver(Descriptor descriptor, LifecycleNewTracker tracker, TableMetadata tableMetadata, long keyCount)
    {
        // The version is decided for the indexes written, which a concurrent CREATE or DROP INDEX can't change.
        Set<StorageAttachedIndex> indexes = getIndexes();
        IndexDescriptor indexDescriptor = IndexDescriptor.empty(descriptor, tableMetadata.comparator, currentVersion(indexes));
        try
        {
            return new StorageAttachedIndexWriter(indexDescriptor, tableMetadata, indexes, tracker, keyCount, baseCfs.metric);
        }
        catch (Throwable t)
        {
            String message = "Unable to create storage-attached index writer on SSTable flush." +
                             " All indexes from this table are going to be marked as non-queryable and will need to be rebuilt.";
            logger.error(indexDescriptor.logMessage(message), t);
            indices.forEach(StorageAttachedIndex::makeIndexNonQueryable);
            return null;
        }
    }

    @Override
    public boolean handles(IndexTransaction.Type type)
    {
        // to skip CleanupGCTransaction and IndexGCTransaction
        return type == IndexTransaction.Type.UPDATE;
    }

    @Override
    public Set<Component> componentsForNewSSTable()
    {
        // The writer decides its version when it opens, and the TOC lists the components it writes.
        return IndexDescriptor.componentsForNewlyFlushedSSTable(indices, version, baseCfs.metadata().hasClustering());
    }

    @Override
    public Set<Component> activeComponents(SSTableReader sstable)
    {
        return activeComponents(descriptorFor(sstable));
    }

    /**
     * Returns the active components tracked by the supplied descriptor.
     */
    Set<Component> activeComponents(IndexDescriptor indexDescriptor)
    {
        Set<Component> components = indexDescriptor
                                    .perSSTableComponents()
                                    .all()
                                    .stream()
                                    .map(IndexComponent::asCustomComponent)
                                    .collect(Collectors.toSet());

        for (StorageAttachedIndex index : indices)
        {
            indexDescriptor.perIndexComponents(index.getIndexContext())
                           .all()
                           .stream()
                           .map(IndexComponent::asCustomComponent)
                           .forEach(components::add);
        }

        return components;
    }

    @Override
    public void handleNotification(INotification notification, Object sender)
    {
        // unfortunately, we can only check the type of notification via instanceof :(
        if (notification instanceof SSTableAddedNotification)
        {
            SSTableAddedNotification notice = (SSTableAddedNotification) notification;

            // Avoid validation for index files just written following Memtable flush. ZCS streaming should
            // validate index checksum. Also avoid validation for UNKNOWN operations (imports) as they
            // are already validated in SSTableImporter.
            boolean validate = notice.fromStreaming() || 
                              (!notice.memtable().isPresent() && notice.operationType != OperationType.UNKNOWN);
            onSSTableChanged(Collections.emptySet(), Lists.newArrayList(notice.added), indices, validate);
        }
        else if (notification instanceof SSTableListChangedNotification)
        {
            SSTableListChangedNotification notice = (SSTableListChangedNotification) notification;

            // Avoid validation for index files just written during compaction.
            onSSTableChanged(notice.removed, notice.added, indices, false);
        }
        else if (notification instanceof MemtableRenewedNotification)
        {
            Memtable renewed = ((MemtableRenewedNotification) notification).renewed;
            indices.forEach(index -> index.getIndexContext().renewMemtable(renewed));
            memtableVersions.keySet().removeIf(memtable -> memtable != renewed);
        }
        else if (notification instanceof MemtableDiscardedNotification)
        {
            // every index stops reading the memtable before its memory is freed, even if another index fails to
            Memtable discarded = ((MemtableDiscardedNotification) notification).memtable;
            Throwable failure = null;
            // stopping last: an index is added to it before it leaves indices
            for (StorageAttachedIndex index : Iterables.concat(indices, stopping))
            {
                try
                {
                    index.getIndexContext().discardMemtable(discarded);
                }
                catch (Throwable t)
                {
                    failure = Throwables.merge(failure, t);
                }
            }
            memtableVersions.remove(discarded);
            Throwables.maybeFail(failure);
        }
    }

    void prepareIndexSSTablesForRebuild(Collection<SSTableReader> ss, StorageAttachedIndex index)
    {
        try
        {
            index.getIndexContext().prepareSSTablesForRebuild(ss);
        }
        catch (Throwable t)
        {
            // Mark the index non-queryable, as its view may be compromised.
            index.makeIndexNonQueryable();

            throw Throwables.unchecked(t);
        }
    }

    /**
     * This method is synchronized to avoid concurrent initialization tasks validating same per-SSTable files.
     *
     * @return the set of column indexes that were marked as non-queryable as a result of their per-SSTable index
     * files being corrupt or being unable to successfully update their views
     */
    public synchronized Set<StorageAttachedIndex> onSSTableChanged(Collection<SSTableReader> removed, Iterable<SSTableReader> added,
                                                            Set<StorageAttachedIndex> indexes, boolean validate)
    {
        Optional<Set<SSTableContext>> optValid = contextManager.update(removed, added, validate, indices);
        if (optValid.isEmpty())
        {
            // This means at least one sstable had invalid per-sstable components, so mark all indexes non-queryable.
            indices.forEach(StorageAttachedIndex::makeIndexNonQueryable);
            return indexes;
        }

        Set<StorageAttachedIndex> incomplete = new HashSet<>();

        for (StorageAttachedIndex index : indexes)
        {
            Set<SSTableContext> invalid = index.getIndexContext().onSSTableChanged(removed, optValid.get(), validate);

            if (!invalid.isEmpty())
            {
                // Mark the index non-queryable, as its view may be compromised, and incomplete, for our callers.
                index.makeIndexNonQueryable();
                incomplete.add(index);
            }
        }
        return incomplete;
    }

    public void validateComponents(SSTableReader sstable, boolean validateChecksum) throws CorruptIndexException
    {
        IndexDescriptor indexDescriptor = descriptorFor(sstable);
        if (!indexDescriptor.perSSTableComponents().isValid(validateChecksum))
            throw new CorruptIndexException("Failed validation of per-SSTable components", sstable.getFilename());

        for (StorageAttachedIndex index : indices)
        {
            IndexContext ctx = index.getIndexContext();
            if (!indexDescriptor.perIndexComponents(ctx).isValid(validateChecksum))
                throw new CorruptIndexException("Failed validation of per-column components for " + ctx, sstable.getFilename());
        }
    }

    @Override
    public boolean validateSSTableAttachedIndexes(Collection<SSTableReader> sstables, boolean throwOnIncomplete, boolean validateChecksum)
    {
        boolean complete = true;

        for (SSTableReader sstable : sstables)
        {
            logger.debug("Validating {} SAI indices for {}", indices.size(), sstable.getFilename());
            if (indices.isEmpty())
            {
                logger.debug("No SAI indices to validate for {}", sstable.getFilename());
                return true;
            }
            
            // For validation, we need to load a fresh descriptor to ensure we see the current state of files
            IndexDescriptor indexDescriptor = IndexDescriptor.load(sstable, contexts());
            IndexComponents.ForRead perSSTableComponents = indexDescriptor.perSSTableComponents();

            logger.debug("Per-SSTable components complete: {}", indexDescriptor.perSSTableComponents().isComplete());
            if (indexDescriptor.perSSTableComponents().isComplete())
            {
                perSSTableComponents.validateComponents(sstable, baseCfs.getTracker(), validateChecksum, true);

                for (StorageAttachedIndex index : indices)
                {
                    IndexComponents.ForRead perIndexComponents = indexDescriptor.perIndexComponents(index.getIndexContext());

                    logger.debug("Per-index components complete for {}: {}", index.getIndexContext().getIndexName(), perIndexComponents.isComplete());
                    if (perIndexComponents.isComplete())
                        perIndexComponents.validateComponents(sstable, baseCfs.getTracker(), validateChecksum, true);
                    else if (throwOnIncomplete)
                        throw new IllegalStateException(indexDescriptor.logMessage("Incomplete per-column index build for SSTable " + sstable.descriptor));
                    else
                        complete = false;
                }
            }
            else if (throwOnIncomplete)
            {
                throw new IllegalStateException(indexDescriptor.logMessage("Incomplete per-SSTable index build" + sstable.descriptor));
            }
            else
            {
                complete = false;
            }
        }

        return complete;
    }

    /**
     * open index files by checking number of {@link SSTableContext} and {@link SSTableIndex},
     * so transient open files during validation and files that are still open for in-flight requests will not be tracked.
     *
     * @return total number of open files for all {@link StorageAttachedIndex}es.
     */
    public int openIndexFiles()
    {
        return contextManager.openFiles() + indices.stream().mapToInt(index -> index.getIndexContext().openPerIndexFiles()).sum();
    }

    /**
     * @return total disk usage of all per-sstable index files
     */
    public long diskUsage()
    {
        return contextManager.diskUsage();
    }

    /**
     * @return count of indexes building
     */
    public int totalIndexBuildsInProgress()
    {
        return (int) indices.stream().filter(i -> baseCfs.indexManager.isIndexBuilding(i.getIndexMetadata().name)).count();
    }

    /**
     * @return count of queryable indexes
     */
    public int totalQueryableIndexCount()
    {
        return (int) indices.stream().filter(i -> baseCfs.indexManager.isIndexQueryable(i)).count();
    }

    /**
     * @return count of indexes
     */
    public int totalIndexCount()
    {
        return indices.size();
    }

    /**
     * @return total disk usage of all per-sstable index files and per-column index files
     */
    public long totalDiskUsage()
    {
        // Note that this only account the "active" files. That is, if we have old versions/generations or incomplete
        // build still on disk, those won't be counted. Counting only "live" data here is consistent with the fact
        // that `TableStateMetrics.diskUsagePercentageOfBaseTable` compare the number obtain from this to the base
        // table "live" disk space use. But there is certainly a small risk for being misleading, and where base
        // tables expose both a "liveDiskSpaceUsed" and "totalDiskSpaceUsed", SAI only exposes "diskUsageBytes", which
        // has we just mentioned is the "live" usage. Might be worth improving at some point.
        return diskUsage() + indices.stream().flatMap(i -> i.getIndexContext().getView().getIndexes().stream())
                                    .mapToLong(SSTableIndex::sizeOfPerColumnComponents).sum();
    }

    public TableMetadata metadata()
    {
        return baseCfs.metadata();
    }

    // Needed by CNDB
    public TableQueryMetrics queryMetrics()
    {
        return queryMetrics;
    }

    // Needed by CNDB
    public Optional<TableStateMetrics> stateMetrics()
    {
        return stateMetrics;
    }

    public ColumnFamilyStore table()
    {
        return baseCfs;
    }

    @VisibleForTesting
    public SSTableContextManager sstableContextManager()
    {
        return contextManager;
    }

    /**
     * Returns the {@link IndexDescriptor} for the given {@link SSTableReader} (which must belong to the base table
     * of this group).
     * Note that this always return a non-null value, since all sstables must be indexed, but that descriptor could
     * be "empty" if the sstable has never had an index built yet.
     */
    public IndexDescriptor descriptorFor(SSTableReader sstable)
    {
        return contextManager.getOrLoadIndexDescriptor(sstable, indices);
    }

    /**
     * simulate index loading on restart with index file validation
     */
    @VisibleForTesting
    public void unsafeReload()
    {
        contextManager.clear();
        onSSTableChanged(baseCfs.getLiveSSTables(), Collections.emptySet(), indices, false);
        onSSTableChanged(Collections.emptySet(), baseCfs.getLiveSSTables(), indices, true);
    }

    /**
     * Simulate the index going through a restart of node
     */
    @VisibleForTesting
    public void reset()
    {
        contextManager.clear();
        indices.forEach(index -> index.makeIndexNonQueryable());
        onSSTableChanged(baseCfs.getLiveSSTables(), Collections.emptySet(), indices, false);
    }

    private Set<IndexContext> contexts()
    {
        Set<IndexContext> contexts = Sets.newHashSetWithExpectedSize(indices.size());
        for (StorageAttachedIndex index : indices)
            contexts.add(index.getIndexContext());
        return contexts;
    }

    /**
     * @return the version of the SAI components of new SSTables of the provided table (see
     * {@link Version#forTable(TableMetadata, Collection, Supplier)}), for its indexes and those of its SAI index group
     */
    public static Version versionForNewSSTables(ColumnFamilyStore cfs)
    {
        StorageAttachedIndexGroup group = getIndexGroup(cfs);
        Set<StorageAttachedIndex> indexes = group == null ? Collections.emptySet() : group.getIndexes();
        return Version.current(cfs.keyspace.getName()).forTable(cfs.metadata(), indexes, () -> sstableVersions(cfs, group));
    }

    /**
     * @return the SAI version last decided for the table (see {@link #currentVersion})
     */
    Version version()
    {
        return version;
    }

    /**
     * @return the SAI version of the table for its current indexes (see {@link #currentVersion(Collection)})
     */
    public Version currentVersion()
    {
        return currentVersion(getIndexes());
    }

    /**
     * Decides the SAI version of the table for the provided indexes from the version selected for its keyspace (see
     * {@link Version#forTable}), and records it as the table's version. Memtables created afterwards take the recorded
     * version, while existing memtables keep theirs.
     *
     * @param indexes the indexes written, which a concurrent CREATE or DROP INDEX can't change
     * @return the SAI version of the table for a new memtable or a new write
     */
    public Version currentVersion(Collection<StorageAttachedIndex> indexes)
    {
        TableMetadata table = baseCfs.metadata();
        synchronized (versionLock)
        {
            Version selected = Version.current(table.keyspace);
            Version decided = selected.forTable(table, indexes, () -> sstableVersions(baseCfs, this));
            if (!decided.equals(version))
            {
                if (decided.equals(selected))
                    logger.info("Table {} now uses SAI on-disk format version {}", table, decided);
                else
                    logger.info("Table {} now uses SAI on-disk format version {} instead of the configured {}, " +
                                "which can't write its {}; {} is the newest version {}",
                                table, decided, selected, selected.firstUnwritableIndex(table, indexes), decided,
                                decided.equals(Version.LATEST) ? "this release writes" : "of its existing SAI components");
                version = decided;
            }
            return decided;
        }
    }

    /**
     * @return the SAI version of the memtable indexes of the provided memtable, the same for all of them but those of
     * an index added after it was recorded that it can't write (see {@link IndexContext#initializeMemtableIndex})
     */
    public Version memtableVersion(Memtable memtable)
    {
        return memtableVersions.computeIfAbsent(memtable, m -> currentVersion());
    }

    /**
     * @return the SAI versions of the complete per-SSTable components of the finished SSTables of the provided table, read
     * without adding SSTables to the descriptors tracked by the group
     */
    private static List<Version> sstableVersions(ColumnFamilyStore cfs, @Nullable StorageAttachedIndexGroup group)
    {
        List<Version> versions = new ArrayList<>();
        for (SSTableReader sstable : cfs.getSSTables(SSTableSet.CANONICAL))
        {
            IndexDescriptor tracked = group == null ? null : group.contextManager.trackedIndexDescriptor(sstable);
            IndexDescriptor descriptor = tracked != null && tracked.perSSTableComponents().isComplete()
                                         ? tracked
                                         : IndexDescriptor.load(sstable, Collections.emptySet());
            IndexComponents.ForRead components = descriptor.perSSTableComponents();
            if (components.isComplete())
                versions.add(components.version());
        }
        return versions;
    }

    /**
     * @return the minimum version of the complete per-sstable index components of the sstables of this group,
     * or {@code null} if there are none.
     */
    @Nullable
    public Version getMinVersion()
    {
        Version minVersion = null;
        for (Version sstableVersion : sstableVersions(baseCfs, this))
        {
            if (minVersion == null || sstableVersion.compareTo(minVersion) < 0)
                minVersion = sstableVersion;
        }
        return minVersion;
    }
}
