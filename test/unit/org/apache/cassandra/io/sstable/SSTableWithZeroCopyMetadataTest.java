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

package org.apache.cassandra.io.sstable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.commons.io.FileUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.compaction.SSTableCursor;
import org.apache.cassandra.io.sstable.compaction.SortedStringTableCursor;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderWithFilter;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.sstable.format.bti.BtiTableReader;
import org.apache.cassandra.io.sstable.format.bti.ScrubPartitionIterator;
import org.apache.cassandra.io.sstable.metadata.ZeroCopyMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

@RunWith(Parameterized.class)
public class SSTableWithZeroCopyMetadataTest
{
    private final static Logger logger = LoggerFactory.getLogger(SSTableWithZeroCopyMetadataTest.class);

    private static final String KEYSPACE = "ZeroCopyStreamingTest";
    private static final String TABLE = "Standard1";

    private static final Path UNCOMPRESSED_DATA_DIR = Paths.get("test/data/zcs/uncompressed");
    private static final Path COMPRESSED_DATA_DIR = Paths.get("test/data/zcs/compressed");

    @Parameterized.Parameters(name = "compressed={0}, diskAccessMode={1}")
    public static Object[] parameters()
    {
        return new Object[][]{ { false, Config.DiskAccessMode.standard },
                               { false, Config.DiskAccessMode.mmap },
                               { true, Config.DiskAccessMode.standard },
                               { true, Config.DiskAccessMode.mmap } };
    }

    @Parameterized.Parameter(0)
    public boolean compressed;

    @Parameterized.Parameter(1)
    public Config.DiskAccessMode diskAccessMode;

    private Path dataDir;
    private Path tableDataDir;
    private TableMetadataRef metadataRef;
    private ColumnFamilyStore realm;

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.partitioner = Murmur3Partitioner.class.getName();
            return config;
        });
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        StorageService.instance.initServer();
    }

    @Before
    public void beforeTest() throws IOException
    {
        DatabaseDescriptor.setDiskAccessMode(diskAccessMode);
        dataDir = Files.createTempDirectory("zcs-" + (compressed ? "compressed" : "uncompressed"));
        FileUtils.copyDirectory((compressed ? COMPRESSED_DATA_DIR : UNCOMPRESSED_DATA_DIR).toFile(), dataDir.toFile());
        tableDataDir = dataDir.resolve(KEYSPACE).resolve(TABLE);
        metadataRef = Schema.instance.getTableMetadataRef(KEYSPACE, TABLE);
        realm = ColumnFamilyStore.getIfExists(metadataRef.keyspace, metadataRef.name);
        realm.disableAutoCompaction();
    }

    @After
    public void afterTest() throws IOException
    {
        realm.truncateBlockingWithoutSnapshot();
        LifecycleTransaction.waitForDeletions();
        FileUtils.deleteDirectory(dataDir.toFile());
    }

    @Test
    public void testStreamingEntireSSTables() throws ExecutionException, InterruptedException
    {
        DatabaseDescriptor.getRawConfig().stream_entire_sstables = true;
        testStreamingSSTables();
    }

    @Test
    public void testStreamingPartialSSTables() throws ExecutionException, InterruptedException
    {
        DatabaseDescriptor.getRawConfig().stream_entire_sstables = false;
        testStreamingSSTables();
    }

    private void testStreamingSSTables() throws ExecutionException, InterruptedException
    {
        SSTableLoader.Client client = new SSTableLoader.Client()
        {
            @Override
            public void init(String keyspace)
            {
                for (Replica replica : StorageService.instance.getLocalReplicas(keyspace))
                    addRangeForEndpoint(replica.range(), FBUtilities.getBroadcastAddressAndPort());
            }

            @Override
            public TableMetadataRef getTableMetadata(String tableName)
            {
                return metadataRef;
            }
        };
        try
        {
            SSTableLoader loader = new SSTableLoader(new File(tableDataDir), client, new OutputHandler.LogOutput(logger));
            loader.stream().get();
        }
        finally
        {
            client.stop();
        }
        assertThat(realm.getLiveSSTables()).hasSize(4);

        realm.forceMajorCompaction();

        assertThat(realm.getLiveSSTables()).hasSizeLessThan(4);
    }


    @Test
    public void testIterations()
    {
        LifecycleTransaction.getFiles(tableDataDir, (file, fileType) -> Descriptor.fromFilenameWithComponent(file).right == Components.DATA, Directories.OnTxnErr.THROW).forEach(file -> {
            Descriptor desc = Descriptor.fromFilename(file);
            SSTableReader sstable = desc.getFormat().getReaderFactory().loadingBuilder(desc, metadataRef, desc.discoverComponents()).build(realm, true, false);
            assertThatCode(() -> {
                assertThat(sstable.getSSTableMetadata().zeroCopyMetadata.exists()).isTrue();
                try
                {
                    checkSSTableReader(sstable);
                    checkVerifier(sstable);
                    checkScrubber(sstable);
                }
                catch (IOException e)
                {
                    throw new RuntimeException(e);
                }
                finally
                {
                    if (sstable.selfRef().globalCount() > 0) sstable.selfRef().release();
                }
            }).describedAs(sstable.toString()).doesNotThrowAnyException();
        });
    }

    /**
     * The key range read without opening the sstable (what {@code sstablemetadata} prints) must be the one of the
     * slice, not the one of the partition index the slice shares with the original sstable.
     */
    @Test
    public void testReadKeyRange()
    {
        AtomicInteger narrowed = new AtomicInteger();
        LifecycleTransaction.getFiles(tableDataDir, (file, fileType) -> Descriptor.fromFilenameWithComponent(file).right == Components.DATA, Directories.OnTxnErr.THROW).forEach(file -> {
            Descriptor desc = Descriptor.fromFilename(file);
            SSTableReader sstable = desc.getFormat().getReaderFactory().loadingBuilder(desc, metadataRef, desc.discoverComponents()).build(realm, true, false);
            assertThatCode(() -> {
                try
                {
                    ZeroCopyMetadata zeroCopyMetadata = StatsComponent.load(desc).statsMetadata().zeroCopyMetadata;
                    assertThat(zeroCopyMetadata.exists()).isTrue();
                    IPartitioner partitioner = sstable.getPartitioner();

                    Pair<DecoratedKey, DecoratedKey> keyRange = desc.getFormat().getReaderFactory().readKeyRange(desc, partitioner, zeroCopyMetadata);
                    assertThat(keyRange.left).isEqualTo(partitioner.decorateKey(zeroCopyMetadata.firstKey())).isEqualTo(sstable.getFirst());
                    assertThat(keyRange.right).isEqualTo(partitioner.decorateKey(zeroCopyMetadata.lastKey())).isEqualTo(sstable.getLast());

                    // without the zero-copy metadata, the key range is the one of the whole partition index
                    Pair<DecoratedKey, DecoratedKey> indexKeyRange = desc.getFormat().getReaderFactory().readKeyRange(desc, partitioner);
                    assertThat(indexKeyRange.left).isLessThanOrEqualTo(keyRange.left);
                    assertThat(indexKeyRange.right).isGreaterThanOrEqualTo(keyRange.right);
                    if (!indexKeyRange.equals(keyRange))
                        narrowed.incrementAndGet();
                }
                finally
                {
                    if (sstable.selfRef().globalCount() > 0) sstable.selfRef().release();
                }
            }).describedAs(sstable.toString()).doesNotThrowAnyException();
        });
        // at least one of the test sstables is a slice that does not cover its whole partition index
        assertThat(narrowed.get()).isPositive();
    }

    /**
     * A partial sstable written by zero-copy streaming may have neither TOC nor bloom filter. Opening it rebuilds the
     * filter from the keys of its slice, not from those of the whole partition index it shares with other slices.
     */
    @Test
    public void testOpenWithoutFilterAndToc()
    {
        List<SSTableReader> sstables = openAll(true);
        boolean handedOver = false;
        try
        {
            Map<SSTableReader, Set<DecoratedKey>> keysBySSTable = new HashMap<>();
            Set<DecoratedKey> allKeys = new HashSet<>();
            for (SSTableReader sstable : sstables)
            {
                assertThat(sstable.getSSTableMetadata().zeroCopyMetadata.exists()).isTrue();
                assertThat(sstable.descriptor.fileFor(Components.FILTER).exists()).isTrue();
                assertThat(TOCComponent.loadTOC(sstable.descriptor)).containsAll(sstable.components());
                IFilter filter = ((SSTableReaderWithFilter) sstable).getFilter();
                assertThat(filter.isInformative()).isTrue();
                // the filter is sized for the keys of the slice, not for the rows of the original sstable
                long totalRows = sstable.getSSTableMetadata().totalRows;
                long estimatedKeys = sstable.getSSTableMetadata().zeroCopyMetadata.estimatedKeys();
                double fpChance = metadataRef.getLocal().params.bloomFilterFpChance;
                assertThat(estimatedKeys).isPositive().isLessThan(totalRows);
                assertThat(filter.offHeapSize()).isEqualTo(FilterFactory.getFilterOffHeapSize(estimatedKeys, fpChance))
                                                .isLessThan(FilterFactory.getFilterOffHeapSize(totalRows, fpChance));
                List<DecoratedKey> keys = keys(sstable);
                assertThat(keys).isNotEmpty();
                assertThat(keys.get(0)).isEqualTo(sstable.getFirst());
                assertThat(keys.get(keys.size() - 1)).isEqualTo(sstable.getLast());
                keysBySSTable.put(sstable, new HashSet<>(keys));
                allKeys.addAll(keys);
            }

            // the four sstables are two slices, each twice, sharing one partition index
            for (SSTableReader sstable : sstables)
            {
                Set<DecoratedKey> keys = keysBySSTable.get(sstable);
                IFilter filter = ((SSTableReaderWithFilter) sstable).getFilter();
                int outside = 0;
                int falsePositives = 0;
                for (DecoratedKey key : allKeys)
                {
                    long position = sstable.getPosition(key, SSTableReader.Operator.EQ);
                    if (keys.contains(key))
                    {
                        assertThat(filter.isPresent(key)).isTrue();
                        assertThat(position).isGreaterThanOrEqualTo(0);
                    }
                    else
                    {
                        outside++;
                        if (filter.isPresent(key))
                            falsePositives++;
                        assertThat(position).isEqualTo(-1);
                    }
                }
                assertThat(outside).isPositive();
                // the table's false positive chance is 0.01; the slice estimate undercounts the keys, hence the margin
                assertThat((double) falsePositives / outside)
                .describedAs("%d false positives out of %d keys", falsePositives, outside)
                .isLessThan(0.05);
            }

            realm.addSSTables(sstables);
            handedOver = true;
            realm.forceMajorCompaction();
            assertThat(liveKeys()).containsExactlyInAnyOrderElementsOf(allKeys);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        finally
        {
            if (!handedOver)
                sstables.forEach(sstable -> sstable.selfRef().release());
        }
    }

    /**
     * The full range of a slice, read by the full-range scanner and by compaction, starts at the first partition of the
     * slice; an empty range does not seek outside the slice.
     */
    @Test
    public void testFullRangeAndCompactionByIterators()
    {
        List<SSTableReader> sstables = openAll(false);
        boolean handedOver = false;
        try
        {
            Map<DecoratedKey, Integer> allRows = new HashMap<>();
            for (SSTableReader sstable : sstables)
            {
                ZeroCopyMetadata zeroCopyMetadata = sstable.getSSTableMetadata().zeroCopyMetadata;
                SSTableReader.PartitionPositionBounds bounds = sstable.getPositionsForFullRange();
                assertThat(bounds.lowerPosition).isEqualTo(zeroCopyMetadata.dataStart);
                assertThat(bounds.upperPosition).isEqualTo(zeroCopyMetadata.dataEnd);

                Map<DecoratedKey, Integer> rows = rowsByKey(sstable);
                assertThat(new ArrayList<>(rows.keySet())).isEqualTo(keys(sstable));
                allRows.putAll(rows);

                Token last = sstable.getLast().getToken();
                Range<Token> afterLast = new Range<>(last, last.nextValidToken());
                try (SSTableCursor cursor = new SortedStringTableCursor(sstable, afterLast))
                {
                    assertThat(cursor.advance()).isEqualTo(SSTableCursor.Type.EXHAUSTED);
                }
            }

            realm.addSSTables(sstables);
            handedOver = true;
            try (WithProperties properties = new WithProperties().set(ALLOW_CURSOR_COMPACTION, false))
            {
                realm.forceMajorCompaction();
            }
            Map<DecoratedKey, Integer> compactedRows = new HashMap<>();
            for (SSTableReader sstable : realm.getLiveSSTables())
                compactedRows.putAll(rowsByKey(sstable));
            assertThat(compactedRows).isEqualTo(allRows);
        }
        finally
        {
            if (!handedOver)
                sstables.forEach(sstable -> sstable.selfRef().release());
        }
    }

    /**
     * Opens the test sstables online, after deleting their bloom filter and TOC if asked to.
     */
    private List<SSTableReader> openAll(boolean deleteFilterAndToc)
    {
        List<SSTableReader> sstables = new ArrayList<>();
        try
        {
            LifecycleTransaction.getFiles(tableDataDir,
                                          (f, type) -> Descriptor.fromFilenameWithComponent(f).right == Components.DATA,
                                          Directories.OnTxnErr.THROW)
                                .forEach(file -> {
                                    Descriptor desc = Descriptor.fromFilename(file);
                                    if (deleteFilterAndToc)
                                    {
                                        assertThat(desc.fileFor(Components.FILTER).tryDelete()).isTrue();
                                        assertThat(desc.fileFor(Components.TOC).tryDelete()).isTrue();
                                    }
                                    sstables.add(desc.getFormat()
                                                     .getReaderFactory()
                                                     .loadingBuilder(desc, metadataRef, desc.discoverComponents())
                                                     .build(realm, true, true));
                                });
            return sstables;
        }
        catch (RuntimeException | Error e)
        {
            sstables.forEach(sstable -> sstable.selfRef().release());
            throw e;
        }
    }

    /**
     * The number of rows of each partition, read through the full-range scanner, in the order of the sstable.
     */
    private static Map<DecoratedKey, Integer> rowsByKey(SSTableReader sstable)
    {
        Map<DecoratedKey, Integer> rows = new LinkedHashMap<>();
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    int count = 0;
                    while (partition.hasNext())
                    {
                        partition.next();
                        count++;
                    }
                    rows.put(partition.partitionKey(), count);
                }
            }
        }
        return rows;
    }

    private List<DecoratedKey> liveKeys()
    {
        List<DecoratedKey> keys = new ArrayList<>();
        for (SSTableReader sstable : realm.getLiveSSTables())
            keys.addAll(keys(sstable));
        return keys;
    }

    private static List<DecoratedKey> keys(SSTableReader sstable)
    {
        List<DecoratedKey> keys = new ArrayList<>();
        try (KeyReader it = sstable.keyReader())
        {
            while (!it.isExhausted())
            {
                keys.add(sstable.decorateKey(it.key()));
                it.advance();
            }
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        return keys;
    }

    private void checkScrubber(SSTableReader sstable)
    {
        IScrubber.Options options = IScrubber.options()
                                             .skipCorrupted(false)
                                             .checkData(true)
                                             .reinsertOverflowedTTLRows(false)
                                             .build();
        try (IScrubber scrubber = sstable.descriptor.getFormat().getScrubber(realm, LifecycleTransaction.offline(OperationType.SCRUB, sstable), new OutputHandler.LogOutput(), options))
        {
            IScrubber.ScrubResult result = scrubber.scrubWithResult();
            assertThat(result.badPartitions).isZero();
        }
    }

    private void checkVerifier(SSTableReader sstable)
    {
        IVerifier.Options options = IVerifier.options()
                                             .extendedVerification(true)
                                             .checkVersion(false)
                                             .quick(false)
                                             .build();

        try (IVerifier verifier = sstable.getVerifier(realm, new OutputHandler.LogOutput(), false, options))
        {
            verifier.verify();
        }
    }

    private void checkSSTableReader(SSTableReader sstable) throws IOException
    {
        List<DecoratedKey> keys = new ArrayList<>();
        try (RandomAccessReader dataReader = sstable.openDataReader(ReadPattern.SEQUENTIAL))
        {
            checkAllKeysIterator(sstable, dataReader, keys);
            checkSrubPartitionsIterator(sstable, dataReader, keys);

            // test getting and iterating over a single partition
            for (DecoratedKey key : keys)
            {
                int idx = keys.indexOf(key);

                // EQ position
                long eqPos = sstable.getPosition(key, SSTableReader.Operator.EQ);
                dataReader.seek(eqPos);
                ByteBuffer keyFromDataFile = ByteBufferUtil.readWithShortLength(dataReader);
                assertThat(sstable.getPartitioner().decorateKey(keyFromDataFile)).isEqualTo(key);

                // GE position
                long gePos = sstable.getPosition(key, SSTableReader.Operator.GE);
                assertThat(gePos).isEqualTo(eqPos); // because the key exists

                // GT position
                long gtPos = sstable.getPosition(key, SSTableReader.Operator.GT);
                if (idx != keys.size() - 1)
                {
                    DecoratedKey nextKey = keys.get(idx + 1);
                    long nextEqPos = sstable.getPosition(nextKey, SSTableReader.Operator.EQ);
                    assertThat(gtPos).isGreaterThan(eqPos);
                    assertThat(gtPos).isEqualTo(nextEqPos);
                }

                if (idx == 0)
                    assertThat(key).isEqualTo(sstable.first);
                if (idx == keys.size() - 1)
                    assertThat(key).isEqualTo(sstable.last);

                try (UnfilteredRowIterator it = sstable.simpleIterator(dataReader, key, sstable.getDataFileSliceDescriptor().dataStart, false))
                {
                    while (it.hasNext())
                    {
                        Unfiltered next = it.next();
                        next.validateData(sstable.metadata());
                    }
                }

                try (UnfilteredRowIterator it = sstable.rowIterator(key, Slices.ALL, ColumnFilter.NONE, false, SSTableReadsListener.NOOP_LISTENER))
                {
                    while (it.hasNext())
                    {
                        Unfiltered next = it.next();
                        next.validateData(sstable.metadata());
                    }
                }
            }
        }
    }

    private static void checkSrubPartitionsIterator(SSTableReader sstable, RandomAccessReader dataReader, List<DecoratedKey> keys) throws IOException
    {
        try (ScrubPartitionIterator it = ((BtiTableReader) sstable).scrubPartitionsIterator())
        {
            while (!it.isExhausted())
            {
                dataReader.seek(it.dataPosition());
                ByteBuffer keyFromDataFile = ByteBufferUtil.readWithShortLength(dataReader);
                DecoratedKey key = sstable.getPartitioner().decorateKey(keyFromDataFile);
                assertThat(keys).contains(key);
                it.advance();
            }
        }
    }

    private static void checkAllKeysIterator(SSTableReader sstable, RandomAccessReader dataReader, List<DecoratedKey> keys) throws IOException
    {
        try (KeyReader it = sstable.keyReader())
        {
            while (!it.isExhausted())
            {
                ByteBuffer keyFromIterator = it.key();
                dataReader.seek(it.dataPosition());
                ByteBuffer keyFromDataFile = ByteBufferUtil.readWithShortLength(dataReader);
                DecoratedKey key = sstable.getPartitioner().decorateKey(keyFromDataFile);
                assertThat(keyFromIterator).isEqualTo(keyFromDataFile);
                assertThat(key).isGreaterThanOrEqualTo(sstable.first);
                assertThat(key).isLessThanOrEqualTo(sstable.last);
                keys.add(key);
                it.advance();
            }
        }
    }
}
