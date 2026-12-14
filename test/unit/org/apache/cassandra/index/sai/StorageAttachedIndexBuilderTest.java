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

package org.apache.cassandra.index.sai;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.Iterables;
import org.awaitility.Awaitility;
import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;

import static org.assertj.core.api.Assertions.assertThat;

public class StorageAttachedIndexBuilderTest extends SAITester
{
    private static volatile ColumnFamilyStore columnFamilyStore;
    private static volatile boolean descriptorCacheEvicted;

    /**
     * An index build reads the whole sstable, so it must not populate the chunk cache. BTI reads the key of a partition
     * without a row index entry from the data file, and does so through the chunk cache when it looks a partition up
     * by key, so the build must take the data positions from its key reader instead.
     */
    @Test
    public void testIndexBuildBypassesChunkCache()
    {
        // BIG reads keys from its primary index only, so the assertion would hold trivially
        Assume.assumeTrue(BtiFormat.isSelected());
        assertThat(ChunkCache.instance.isEnabled()).isTrue();

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, value int, v blob) " +
                    "WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 16}");
        // Partitions smaller than column_index_size (4KiB in the test configuration) have no row index entry. They add
        // up to several chunks of the data file.
        int partitions = 1000;
        for (int pk = 0; pk < partitions; pk++)
            execute("INSERT INTO %s (pk, value, v) VALUES (?, ?, ?)", pk, pk % 10, ByteBuffer.wrap(new byte[100]));
        flush();

        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        ChunkCache.instance.invalidateFileNow(sstable.getDataFile());

        createIndex(String.format(CREATE_INDEX_TEMPLATE, "value"));

        assertThat(ChunkCache.instance.sizeOfFile(sstable.getDataFile())).isEqualTo(0);
        // the data positions the build took from the key reader are right
        assertThat(execute("SELECT pk FROM %s WHERE value = 3").size()).isEqualTo(partitions / 10);
    }

    @Test
    public void testRegisterComponentsFromBuildDescriptorAfterCacheEviction() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, value int)");
        execute("INSERT INTO %s (id, value) VALUES ('k1', 1)");
        flush();

        columnFamilyStore = getCurrentColumnFamilyStore();
        descriptorCacheEvicted = false;

        Injection evictDescriptorCache = Injections.newCustom("evict_descriptor_cache_after_sai_build")
                                                    .add(InvokePointBuilder.newInvokePoint()
                                                                           .onClass(StorageAttachedIndexBuilder.class)
                                                                           .onMethod("completeSSTable")
                                                                           .after("INVOKE " + StorageAttachedIndexWriter.class.getName() + ".complete"))
                                                    .add(ActionBuilder.newActionBuilder()
                                                                      .actions()
                                                                      .doAction(Expression.expr(StorageAttachedIndexBuilderTest.class.getName())
                                                                                          .method("evictDescriptorCache")
                                                                                          .args()))
                                                    .build();

        try
        {
            Injections.inject(evictDescriptorCache);

            createIndex(String.format(CREATE_INDEX_TEMPLATE, "value"));
            Awaitility.await("Byteman called to clear SSTableContextManager")
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(descriptorCacheEvicted).isTrue());

            StorageAttachedIndexGroup group = Objects.requireNonNull(StorageAttachedIndexGroup.getIndexGroup(columnFamilyStore));
            SSTableReader sstable = Iterables.getOnlyElement(columnFamilyStore.getLiveSSTables());

            // there is one descriptor populated by index build and it has all built index components
            assertThat(group.sstableContextManager().getDescriptorCount()).isEqualTo(1);
            assertCompleteComponents(group, sstable);

            // now clear the cached descriptor and reload from TOC
            group.sstableContextManager().clear();
            assertThat(group.sstableContextManager().getDescriptorCount()).isEqualTo(0);

            assertCompleteComponents(group, sstable);
        }
        finally
        {
            columnFamilyStore = null;
        }
    }

    // called by byteman
    @SuppressWarnings("unused")
    public static void evictDescriptorCache()
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(columnFamilyStore);
        if (group == null)
            throw new IllegalStateException("Storage-attached index group is not registered");

        group.sstableContextManager().clear();
        descriptorCacheEvicted = true;
    }

    private void assertCompleteComponents(StorageAttachedIndexGroup group, SSTableReader sstable)
    {
        IndexDescriptor descriptor = group.descriptorFor(sstable);
        assertThat(descriptor.perSSTableComponents().isComplete()).isTrue();
        for (StorageAttachedIndex index : group.getIndexes())
            assertThat(descriptor.perIndexComponents(index.getIndexContext()).isComplete()).isTrue();
    }
}
