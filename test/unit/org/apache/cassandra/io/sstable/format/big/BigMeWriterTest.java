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

package org.apache.cassandra.io.sstable.format.big;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.google.common.collect.Iterables;
import net.jpountz.lz4.LZ4Factory;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.config.StartupChecksOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.BufferClusteringBound;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnwritableDroppedColumnException;
import org.apache.cassandra.db.streaming.CassandraOutgoingFile;
import org.apache.cassandra.db.streaming.DseStreamTestUtil;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.DseStartupChecks;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.apache.cassandra.db.streaming.DseStreamTestUtil.contentOf;
import static org.apache.cassandra.db.streaming.DseStreamTestUtil.deleteComponents;
import static org.apache.cassandra.db.streaming.DseStreamTestUtil.rewrite;
import static org.apache.cassandra.db.streaming.DseStreamTestUtil.streamToThisNode;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The writer of big {@code me} sstables of a node in {@code storage_compatibility_mode: DSE_5_1}, which this JVM is
 * initialised in: the node writes {@code me} on flush,
 * compaction, scrub and upgradesstables, and the sstables DSE 5.1.51 wrote (the user sstables of the DSE 5.1.51
 * fixtures), rewritten here from the rows this software reads in them, come out with the very bytes DSE 5.1.51 wrote,
 * component by component, but for the order of the lines of {@code TOC.txt}; the host id and the commit log intervals
 * of the statistics, the only fields that depend on the node and its commit log rather than on the rows, are given
 * DSE's values. The big {@code nb} and {@code oa} sstables stay readable while {@code me} is written.
 */
public class BigMeWriterTest extends CQLTester
{
    private static final String KS = "test_ks";
    private static final String LZ4_64K = " WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 64}";

    /** The components of a compressed big me sstable, which DSE 5.1.51 writes, but for the TOC. */
    private static final List<Component> COMPONENTS = List.of(Components.DATA, Components.COMPRESSION_INFO,
                                                              Components.DIGEST, Components.FILTER,
                                                              BigFormat.Components.PRIMARY_INDEX,
                                                              BigFormat.Components.SUMMARY, Components.STATS);

    /** The components that hold the compressed bytes, or are computed from them (the digest, the ratio). */
    private static final Set<Component> OF_THE_COMPRESSED_BYTES = Set.of(Components.DATA, Components.COMPRESSION_INFO,
                                                                         Components.DIGEST, Components.STATS);

    private static WithProperties allowDdl;

    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    /** This JVM is the node in the DSE 5.1 compatibility mode, from its first initialisation on. */
    @BeforeClass
    public static void setUpClass()
    {
        // the schema is frozen in the mode
        allowDdl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
        Config config = DatabaseDescriptor.loadConfig();
        config.storage_compatibility_mode = StorageCompatibilityMode.DSE_5_1;
        config.paxos_variant = Config.PaxosVariant.v1;
        config.uuid_sstable_identifiers_enabled = false;
        config.sstable.selected_format = BigFormat.NAME;
        DatabaseDescriptor.daemonInitialization(() -> config);
        CQLTester.setUpClass();
        Guardrails.instance.setCompactTablesEnabled(true);
    }

    @AfterClass
    public static void clearAllowDdl()
    {
        allowDdl.close();
    }

    /**
     * Flush, compaction, scrub and upgradesstables (which the guards of the mode let run in it) all write big me; the
     * old sstables of a rewrite are replaced.
     */
    @Test
    public void theNodeWritesBigMeOnEveryRewrite() throws Throwable
    {
        assertThat(DseCompat.isDse51()).isTrue();
        Version latest = BigFormat.getInstance().getLatestVersion();
        assertThat(latest.version).isEqualTo(DseCompatibilityConfig.DSE_51_BIG_VERSION);
        assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion()).isEqualTo(latest);

        createTable("CREATE TABLE %s (k int, c int, v text, l list<int>, PRIMARY KEY (k, c))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int flush = 0; flush < 2; flush++)
        {
            for (int k = 0; k < 10; k++)
                execute("INSERT INTO %s (k, c, v, l) VALUES (?, ?, ?, ?)", k, flush, "v" + k, List.of(k, flush));
            flush();
        }
        assertThat(cfs.getLiveSSTables()).hasSize(2);
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertWrittenForDse51(sstable);

        cfs.forceMajorCompaction();
        assertThat(cfs.getLiveSSTables()).hasSize(1);
        SSTableReader compacted = cfs.getLiveSSTables().iterator().next();
        assertWrittenForDse51(compacted);
        assertRowCount(execute("SELECT * FROM %s"), 20);
        assertRows(execute("SELECT v, l FROM %s WHERE k = 3 AND c = 1"), row("v3", List.of(3, 1)));

        assertThat(CompactionManager.instance.performScrub(cfs, new IScrubber.Options.Builder().checkData().build(), 1))
        .isEqualTo(CompactionManager.AllSSTableOpStatus.SUCCESSFUL);
        assertThat(cfs.getLiveSSTables()).hasSize(1).doesNotContain(compacted);
        SSTableReader scrubbed = cfs.getLiveSSTables().iterator().next();
        assertWrittenForDse51(scrubbed);

        assertThat(StorageService.instance.upgradeSSTables(KEYSPACE, false, cfs.name)).isZero();
        assertThat(cfs.getLiveSSTables()).hasSize(1).doesNotContain(scrubbed);
        assertWrittenForDse51(cfs.getLiveSSTables().iterator().next());
        assertRowCount(execute("SELECT * FROM %s"), 20);
        assertRows(execute("SELECT v, l FROM %s WHERE k = 3 AND c = 1"), row("v3", List.of(3, 1)));
    }

    /**
     * A row whose list is appended to and whose other list is assigned has a complex deletion for the second only: the
     * first's is LIVE, and the flush writes it in {@code Data.db} as Cassandra 3.x writes it, the delta from the
     * header's minimum local deletion time that a 32-bit reader adds to it to get {@code Integer.MAX_VALUE}, where the
     * same rows written at nb carry the zero delta of this software; this software reads both back as LIVE.
     */
    @Test
    public void aLiveComplexDeletionIsWrittenForA32BitReader() throws Throwable
    {
        // uncompressed, so that the bytes of the rows are those of the data file
        createTable("CREATE TABLE %s (k int PRIMARY KEY, l1 list<int>, l2 list<int>) " +
                    "WITH compression = {'enabled': false}");
        execute("UPDATE %s SET l1 = [1], l2 = l2 + [2] WHERE k = 0");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader me = cfs.getLiveSSTables().iterator().next();
        assertThat(me.descriptor.version.version).isEqualTo("me");
        assertThat(me.components()).containsExactlyInAnyOrder(Components.DATA, Components.CRC, Components.DIGEST,
                                                               Components.FILTER, BigFormat.Components.PRIMARY_INDEX,
                                                               BigFormat.Components.SUMMARY, Components.STATS,
                                                               Components.TOC);
        assertLiveAppendedList(me);
        assertRows(execute("SELECT l1, l2 FROM %s WHERE k = 0"), row(List.of(1), List.of(2)));

        Path work = temporaryFolder.newFolder().toPath();
        try
        {
            Path dir = Files.createDirectories(work.resolve(KEYSPACE).resolve(cfs.name));
            Descriptor nbDescriptor = new Descriptor(BigFormat.getInstance().getVersion("nb"), new File(dir), KEYSPACE,
                                                     cfs.name, new SequenceBasedSSTableId(1));
            rewrite(cfs, me, nbDescriptor, 1);
            byte[] meData = Files.readAllBytes(me.descriptor.fileFor(Components.DATA).toPath());
            byte[] nbData = Files.readAllBytes(nbDescriptor.fileFor(Components.DATA).toPath());
            // the LIVE deletion time of l2: at me, the timestamp delta of LIVE followed by the local deletion time
            // delta that a 32-bit reader adds to the minimum to get Integer.MAX_VALUE; at nb, followed by 0
            long minimum = me.header.stats().minLocalDeletionTime;
            long minTimestamp = me.header.stats().minTimestamp;
            byte[] live32 = vints(Long.MIN_VALUE - minTimestamp, Integer.MAX_VALUE - minimum);
            byte[] liveZero = vints(Long.MIN_VALUE - minTimestamp, 0);
            assertThat(indexOf(meData, live32)).isNotNegative();
            assertThat(indexOf(nbData, live32)).isNegative();
            assertThat(indexOf(nbData, liveZero)).isNotNegative();
            // the row is longer by the bytes of the delta, and its size, written before it, by one byte at most
            int longer = live32.length - liveZero.length;
            assertThat(meData.length).isBetween(nbData.length + longer, nbData.length + longer + 1);
            SSTableReader nb = SSTableReader.open(cfs, nbDescriptor, cfs.metadata);
            try
            {
                assertLiveAppendedList(nb);
            }
            finally
            {
                nb.selfRef().release();
            }
        }
        finally
        {
            FileUtils.deleteRecursive(new File(work));
        }
    }

    /** The unsigned vints of {@code values}, one after the other. */
    private static byte[] vints(long... values) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            for (long value : values)
                out.writeUnsignedVInt(value);
            return out.toByteArray();
        }
    }

    /** Whether this software compresses with the native LZ4 library, as DSE 5.1.51 did. */
    private static boolean nativeLz4()
    {
        try
        {
            return LZ4Factory.fastestInstance() == LZ4Factory.nativeInstance();
        }
        catch (LinkageError | RuntimeException e)
        {
            // the native library does not load here
            return false;
        }
    }

    /** The first position of {@code part} in {@code bytes}, or -1. */
    private static int indexOf(byte[] bytes, byte[] part)
    {
        for (int i = 0; i + part.length <= bytes.length; i++)
            if (Arrays.equals(bytes, i, i + part.length, part, 0, part.length))
                return i;
        return -1;
    }

    /** The row of {@link #aLiveComplexDeletionIsWrittenForA32BitReader}, as this software reads it back. */
    private static void assertLiveAppendedList(SSTableReader sstable)
    {
        try (ISSTableScanner scanner = sstable.getScanner(); UnfilteredRowIterator partition = scanner.next())
        {
            Row row = (Row) partition.next();
            ColumnMetadata l1 = sstable.metadata().getColumn(ColumnIdentifier.getInterned("l1", true));
            ColumnMetadata l2 = sstable.metadata().getColumn(ColumnIdentifier.getInterned("l2", true));
            ComplexColumnData assigned = row.getComplexColumnData(l1);
            ComplexColumnData appended = row.getComplexColumnData(l2);
            assertThat(assigned.complexDeletion().isLive()).isFalse();
            assertThat(appended.complexDeletion().isLive()).isTrue();
        }
    }

    /**
     * The user sstables of the DSE 5.1.51 fixtures but the view's (the upgrade does not support materialized views),
     * rewritten from the rows read in them, come out with DSE's bytes (see the class javadoc). The components that hold
     * compressed bytes, or are computed from them, are compared with what DSE 5.1.51 compressed with the native LZ4
     * library only where this software compresses with it too (another implementation need not give the same bytes);
     * the others are compared everywhere.
     */
    @Test
    public void theSSTablesOfDse51AreWrittenAsDse51WroteThem() throws Throwable
    {
        schemaChange("CREATE KEYSPACE IF NOT EXISTS " + KS + " WITH replication = " +
                     "{'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TYPE IF NOT EXISTS " + KS + ".addr (street text, zip int)");
        schemaChange("CREATE TABLE " + KS + ".t (id int, ck text, fu frozen<addr>, l list<int>, m map<text, int>, " +
                     "n bigint, s int static, tp frozen<tuple<int, text>>, u addr, v text, PRIMARY KEY (id, ck))" +
                     LZ4_64K + " AND ID = 6facf040-d9c7-11f1-9bf3-35f92a6d7d8d");
        schemaChange("CREATE TABLE " + KS + ".wide (pk int, ck int, v text, PRIMARY KEY (pk, ck))" + LZ4_64K +
                     " AND ID = 70c51702-d9c7-11f1-9bf3-35f92a6d7d8d");
        // the SASI index is left out: this software has no SASI
        schemaChange("CREATE TABLE " + KS + ".sasi_t (id int PRIMARY KEY, v text)" + LZ4_64K +
                     " AND ID = 71b56a71-d9c7-11f1-9bf3-35f92a6d7d8d");
        schemaChange("CREATE TABLE " + KS + ".compact_dense (id int, ck int, v text, PRIMARY KEY (id, ck))" + LZ4_64K +
                     " AND COMPACT STORAGE AND ID = 72b5ea81-d9c7-11f1-9bf3-35f92a6d7d8d");
        schemaChange("CREATE TABLE " + KS + ".compact_static (id int PRIMARY KEY, a int, b text)" + LZ4_64K +
                     " AND COMPACT STORAGE AND ID = 72ffc4c0-d9c7-11f1-9bf3-35f92a6d7d8d");

        // rows (partitions) of each table, as DSE 5.1.51's flush holds them
        assertSameAsDse51("t", 100);
        assertSameAsDse51("wide", 10);
        assertSameAsDse51("sasi_t", 20);
        assertSameAsDse51("compact_dense", 5);
        assertSameAsDse51("compact_static", 5);
    }

    /**
     * Dropped at a timestamp older than its cells, the column keeps them on read: the compaction, which cannot write
     * them under a header without the column, fails and leaves the sstable in place.
     */
    @Test
    public void aDse51SSTableWithCellsNewerThanTheDropOfTheirColumnIsNotCompacted() throws Throwable
    {
        ColumnFamilyStore cfs = withDse51SSTableAndUDropped("t_dropped_u_early", " USING TIMESTAMP 1");
        SSTableReader dse = Iterables.getOnlyElement(cfs.getLiveSSTables());

        List<Throwable> diskErrors = new ArrayList<>();
        Consumer<Throwable> diskHandler = JVMStabilityInspector.getDiskErrorHandler();
        JVMStabilityInspector.setDiskErrorHandler(diskErrors::add);
        try
        {
            assertThatThrownBy(cfs::forceMajorCompaction)
            .satisfies(e -> assertThat(com.google.common.base.Throwables.getCausalChain(e)).noneMatch(FSWriteError.class::isInstance))
            .rootCause()
            .isInstanceOf(UnwritableDroppedColumnException.class)
            .hasMessageStartingWith("Dropped column u has data newer than its drop")
            .hasMessageEndingWith("DSE 5.1 does not read its type tuple<text, int>");
        }
        finally
        {
            JVMStabilityInspector.setDiskErrorHandler(diskHandler);
        }
        assertThat(diskErrors).isEmpty();
        assertThat(cfs.getLiveSSTables()).containsExactly(dse);
        assertRowCount(execute("SELECT * FROM " + KS + ".t_dropped_u_early"), DseFixtures.COLLECTION_TABLE_COUNT_STAR);
    }

    /**
     * The scrub of the same sstable, which validates the data ({@code nodetool scrub}'s default), fails rather than
     * skipping the partitions it cannot write, which would lose their data, and leaves the sstable in place; so does a
     * garbage collection, without the disk failure policy.
     */
    @Test
    public void aDse51SSTableWithCellsNewerThanTheDropOfTheirColumnIsNotScrubbed() throws Throwable
    {
        ColumnFamilyStore cfs = withDse51SSTableAndUDropped("t_dropped_u_early_scrub", " USING TIMESTAMP 1");
        SSTableReader dse = Iterables.getOnlyElement(cfs.getLiveSSTables());

        List<Throwable> diskErrors = new ArrayList<>();
        Consumer<Throwable> diskHandler = JVMStabilityInspector.getDiskErrorHandler();
        JVMStabilityInspector.setDiskErrorHandler(diskErrors::add);
        try
        {
            IScrubber.Options options = new IScrubber.Options.Builder().checkData().build();
            assertThatThrownBy(() -> CompactionManager.instance.performScrub(cfs, options, 1))
            .rootCause()
            .isInstanceOf(UnwritableDroppedColumnException.class)
            .hasMessageStartingWith("Dropped column u has data newer than its drop");
            assertThat(cfs.getLiveSSTables()).containsExactly(dse);
            assertRowCount(execute("SELECT * FROM " + KS + ".t_dropped_u_early_scrub"),
                           DseFixtures.COLLECTION_TABLE_COUNT_STAR);

            assertThatThrownBy(() -> cfs.garbageCollect(CompactionParams.TombstoneOption.ROW, 1))
            .rootCause()
            .isInstanceOf(UnwritableDroppedColumnException.class);
        }
        finally
        {
            JVMStabilityInspector.setDiskErrorHandler(diskHandler);
        }
        assertThat(diskErrors).isEmpty();
        assertThat(cfs.getLiveSSTables()).containsExactly(dse);
        assertRowCount(execute("SELECT * FROM " + KS + ".t_dropped_u_early_scrub"), DseFixtures.COLLECTION_TABLE_COUNT_STAR);
    }

    /**
     * A dropped column of a type DSE 5.1 reads stays in the header written for DSE 5.1, with its data newer than the
     * drop: sstables opened after the drop, as at a restart, whose headers list it as a dropped column, are compacted.
     */
    @Test
    public void aDroppedColumnOfATypeDse51ReadsKeepsItsDataNewerThanTheDrop() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, x int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int k = 0; k < 2; k++)
        {
            execute("INSERT INTO %s (k, v, x) VALUES (?, ?, ?)", k, k, k);
            flush();
        }
        alterTable("ALTER TABLE %s DROP x USING TIMESTAMP 1");
        List<Descriptor> descriptors = new ArrayList<>();
        cfs.getLiveSSTables().forEach(sstable -> descriptors.add(sstable.descriptor));
        cfs.clearUnsafe();
        List<SSTableReader> reopened = new ArrayList<>();
        for (Descriptor descriptor : descriptors)
            reopened.add(SSTableReader.open(cfs, descriptor, cfs.metadata));
        cfs.getTracker().addInitialSSTables(reopened);

        cfs.forceMajorCompaction();
        SSTableReader compacted = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertWrittenForDse51(compacted);
        assertThat(compacted.header.columns()).anyMatch(c -> c.name.toString().equals("x") && c.isDropped());
        assertRowCount(execute("SELECT * FROM %s"), 2);
    }

    /**
     * Table {@code table} of the schema of DSE 5.1.51's {@code test_ks.t}, with its non-frozen UDT column {@code u}
     * dropped ({@code ALTER TABLE ... DROP u} followed by {@code dropClause}), holding a copy of DSE's sstable of it.
     */
    private ColumnFamilyStore withDse51SSTableAndUDropped(String table, String dropClause) throws Throwable
    {
        schemaChange("CREATE KEYSPACE IF NOT EXISTS " + KS + " WITH replication = " +
                     "{'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TYPE IF NOT EXISTS " + KS + ".addr (street text, zip int)");
        schemaChange("CREATE TABLE " + KS + '.' + table + " (id int, ck text, fu frozen<addr>, l list<int>, " +
                     "m map<text, int>, n bigint, s int static, tp frozen<tuple<int, text>>, u addr, v text, " +
                     "PRIMARY KEY (id, ck))" + LZ4_64K);
        schemaChange("ALTER TABLE " + KS + '.' + table + " DROP u" + dropClause);
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(KS, table);
        cfs.disableAutoCompaction();

        Path fixture = DseFixtures.dse51().tableDirectory(DseFixtures.dse51().userSSTables().resolve(KS), "t");
        Descriptor descriptor = cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables(),
                                                         BigFormat.getInstance().getVersion("me"));
        for (Path file : DseFixtures.dse51().sstableComponents(fixture))
        {
            String name = file.getFileName().toString().replaceFirst("^me-1-big-", "me-" + descriptor.id + "-big-");
            Files.copy(file, descriptor.directory.toPath().resolve(name));
        }
        cfs.addSSTable(SSTableReader.open(cfs, descriptor, cfs.metadata));
        return cfs;
    }

    /**
     * The level of the sstable DSE 5.1.51 wrote for a table with a frozen tuple column, which it names without its
     * FrozenType, is rewritten in its statistics, as LCS and the offline level tools do.
     */
    @Test
    public void theLevelOfADse51SSTableWithATupleColumnIsRewritten() throws Throwable
    {
        Path fixture = DseFixtures.dse51().tableDirectory(DseFixtures.dse51().userSSTables().resolve(KS), "t");
        Path work = temporaryFolder.newFolder().toPath();
        try
        {
            Path dir = Files.createDirectories(work.resolve(KS).resolve(fixture.getFileName()));
            for (Path file : DseFixtures.dse51().sstableComponents(fixture))
                Files.copy(file, dir.resolve(file.getFileName()));
            Descriptor descriptor = Descriptor.fromFile(new File(dir.resolve("me-1-big-Data.db")));
            assertThat(descriptor.getMetadataSerializer().deserialize(descriptor, MetadataType.STATS))
            .extracting(stats -> ((StatsMetadata) stats).sstableLevel).isEqualTo(0);

            descriptor.getMetadataSerializer().mutateLevel(descriptor, 1);

            assertThat(descriptor.getMetadataSerializer().deserialize(descriptor, MetadataType.STATS))
            .extracting(stats -> ((StatsMetadata) stats).sstableLevel).isEqualTo(1);
            // back at level 0, the statistics are DSE 5.1's, byte for byte
            descriptor.getMetadataSerializer().mutateLevel(descriptor, 0);
            assertThat(descriptor.fileFor(Components.STATS).toPath())
            .hasSameBinaryContentAs(fixture.resolve("me-1-big-Statistics.db"));
        }
        finally
        {
            FileUtils.deleteRecursive(new File(work));
        }
    }

    /**
     * The big nb and oa sstables, which this software writes outside the mode, are still read while me is written: a
     * flushed me sstable rewritten at each version is read back with the same rows.
     */
    @Test
    public void theBigNbAndOaSSTablesAreStillRead() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, s set<int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (int pk = 0; pk < 5; pk++)
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, v, s) VALUES (?, ?, ?, ?)", pk, ck, "v" + ck, Set.of(pk, 10 + ck));
        execute("DELETE FROM %s WHERE pk = 4 AND ck = 1");
        flush();
        SSTableReader me = cfs.getLiveSSTables().iterator().next();
        assertWrittenForDse51(me);
        for (String version : new String[]{ "nb", "oa" })
        {
            Version written = BigFormat.getInstance().getVersion(version);
            assertThat(written.isCompatible()).as(version).isTrue();
            assertThat(written.isLatestVersion()).as(version).isFalse();
            Path work = temporaryFolder.newFolder().toPath();
            try
            {
                Path dir = Files.createDirectories(work.resolve(KEYSPACE).resolve(cfs.name));
                Descriptor descriptor = new Descriptor(written, new File(dir), KEYSPACE, cfs.name,
                                                       new SequenceBasedSSTableId(1));
                rewrite(cfs, me, descriptor, 5);
                SSTableReader reader = SSTableReader.open(cfs, descriptor, cfs.metadata);
                try
                {
                    assertThat(reader.descriptor.version.version).isEqualTo(version);
                    assertThat(contentOf(reader)).as(version).isEqualTo(contentOf(me));
                }
                finally
                {
                    reader.selfRef().release();
                }
            }
            finally
            {
                FileUtils.deleteRecursive(new File(work));
            }
        }
        // no version newer than oa is read
        assertThat(BigFormat.getInstance().getVersion("pa").isCompatible()).isFalse();
    }

    /**
     * The 3.x sstables DSE 5.1 wrote can hold the overflowed expiration times of CASSANDRA-14092, which this software
     * reads as times past the cap: the node in the mode compacts them at me as it reads them (here a me sstable,
     * written by this software, holding an expiring cell past the cap; no fixture holds one written by DSE 5.1).
     */
    @Test
    public void aTimePastTheCapInMeIsStillCompacted() throws Throwable
    {
        // just past the cap, and well past it
        long cap = CellData.MAX_DELETION_TIME_2038_LEGACY_CAP;
        long[] times = { cap + 1, cap + 1000 };
        for (long time : times)
        {
            createTable("CREATE TABLE %s (k int, c int, v text, s set<text>, st text static, PRIMARY KEY (k, c))");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.disableAutoCompaction();
            execute("INSERT INTO %s (k, c, v) VALUES (2, 2, 'w')");
            flush();
            Descriptor me = cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables(),
                                                     BigFormat.getInstance().getVersion("me"));
            write(cfs, me, timeCases(cfs.metadata()).get("expiring cell").apply(time));
            SSTableReader written = SSTableReader.open(cfs, me, cfs.metadata);
            Cell<?> before = cellOfKeyOne(written);
            assertThat(before.localDeletionTime()).isEqualTo(time);
            cfs.addSSTable(written);
            assertThat(cfs.getLiveSSTables()).hasSize(2);
            cfs.forceMajorCompaction();
            assertThat(cfs.getLiveSSTables()).hasSize(1);
            SSTableReader compacted = cfs.getLiveSSTables().iterator().next();
            assertWrittenForDse51(compacted);
            // written back as it was read
            Cell<?> after = cellOfKeyOne(compacted);
            assertThat(after.localDeletionTime()).as("time %d", time).isEqualTo(before.localDeletionTime());
            assertThat(after.ttl()).isEqualTo(before.ttl());
            assertThat(after.timestamp()).isEqualTo(before.timestamp());
        }
    }

    /**
     * A cell of a me sstable read with an expiration time past the cap, as the CASSANDRA-14092 overflowed times of
     * the 3.x sstables of DSE 5.1 are read, fails the read of a DSE 5.1 coordinator (version 11) on this replica: the
     * time cannot be sent in 32 bits.
     */
    @Test
    public void aTimePastTheCapFailsTheReadOfADse51Coordinator() throws Throwable
    {
        long time = CellData.MAX_DELETION_TIME_2038_LEGACY_CAP + 1000L;
        createTable("CREATE TABLE %s (k int, c int, v text, s set<text>, st text static, PRIMARY KEY (k, c))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        Descriptor me = cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables(),
                                                 BigFormat.getInstance().getVersion("me"));
        write(cfs, me, timeCases(cfs.metadata()).get("expiring cell").apply(time));
        cfs.addSSTable(SSTableReader.open(cfs, me, cfs.metadata));
        ReadCommand read = PartitionRangeReadCommand.allDataRead(cfs.metadata(), FBUtilities.nowInSeconds());
        ReadResponse response;
        try (ReadExecutionController controller = read.executionController();
             UnfilteredPartitionIterator data = read.executeLocally(controller))
        {
            // serialized again at the coordinator's version, as the data built for it is
            response = ReadResponse.createSimpleDataResponse(data, read.columnFilter());
        }
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            assertThatThrownBy(() -> ReadResponse.serializer.serialize(response, out, MessagingService.VERSION_3014))
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("DSE compatibility mode: local deletion time " + time + " is past 2038 and cannot be " +
                        "serialized at messaging version 11, whose deletion times are 32-bit");
        }
    }

    /** The cell of {@code v} in the row of the partition of key 1 of {@code sstable}. */
    private static Cell<?> cellOfKeyOne(SSTableReader sstable)
    {
        ColumnMetadata v = sstable.metadata().getColumn(ColumnIdentifier.getInterned("v", false));
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    if (Int32Type.instance.compose(partition.partitionKey().getKey()) != 1)
                        continue;
                    return ((Row) partition.next()).getCell(v);
                }
            }
        }
        throw new AssertionError("no partition of key 1 in " + sstable);
    }

    /**
     * The partitions of the cases of the refusal, each with one deletion or expiration time, given: a partition
     * deletion, a row deletion, a cell tombstone, an expiring cell (built with the expiration time itself: the
     * expiration overflow policy caps one computed from a TTL), an expiring row liveness, a complex deletion (a
     * whole-collection assignment), a static row, a range tombstone, and two adjacent range tombstones meeting in a
     * boundary that opens with the time.
     */
    private static Map<String, Function<Long, PartitionUpdate>> timeCases(TableMetadata metadata)
    {
        ColumnMetadata v = metadata.getColumn(ColumnIdentifier.getInterned("v", false));
        ColumnMetadata st = metadata.getColumn(ColumnIdentifier.getInterned("st", false));
        DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(1));
        Clustering<?> clustering = Clustering.make(Int32Type.instance.decompose(1));
        ByteBuffer one = Int32Type.instance.decompose(1);
        ByteBuffer three = Int32Type.instance.decompose(3);
        ByteBuffer five = Int32Type.instance.decompose(5);
        ByteBuffer x = UTF8Type.instance.decompose("x");
        long cap = CellData.MAX_DELETION_TIME_2038_LEGACY_CAP;
        Map<String, Function<Long, PartitionUpdate>> cases = new LinkedHashMap<>();
        cases.put("partition deletion", time -> PartitionUpdate.fullPartitionDelete(metadata, key, 1000, time));
        cases.put("row deletion", time -> {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, 1).timestamp(1000)
                                                                   .nowInSec(time);
            builder.row(1).delete();
            return builder.build();
        });
        cases.put("cell tombstone", time -> PartitionUpdate.singleRowUpdate(metadata, key, BTreeRow.singleCellRow(
            clustering, BufferCell.tombstone(v, 1000, time))));
        cases.put("expiring cell", time -> PartitionUpdate.singleRowUpdate(metadata, key, BTreeRow.singleCellRow(
            clustering, new BufferCell(v, 1000, 100, time, x, null))));
        cases.put("expiring row liveness", time -> PartitionUpdate.singleRowUpdate(
            metadata, key, BTreeRow.noCellLiveRow(clustering, LivenessInfo.withExpirationTime(1000, 100, time))));
        cases.put("complex deletion", time -> {
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, 1).timestamp(1000)
                                                                   .nowInSec(time);
            builder.row(1).add("s", Collections.singleton("a"));
            return builder.build();
        });
        cases.put("static row", time -> PartitionUpdate.singleRowUpdate(metadata, key, BTreeRow.singleCellRow(
            Clustering.STATIC_CLUSTERING, BufferCell.tombstone(st, 1000, time))));
        cases.put("range tombstone bounds", time -> PartitionUpdate.simpleBuilder(metadata, 1).addRangeTombstone(
            new RangeTombstone(Slice.make(BufferClusteringBound.inclusiveStartOf(one),
                                          BufferClusteringBound.inclusiveEndOf(three)),
                               DeletionTime.build(1000, time))).build());
        Slice oneToThree = Slice.make(BufferClusteringBound.inclusiveStartOf(one),
                                      BufferClusteringBound.exclusiveEndOf(three));
        Slice threeToFive = Slice.make(BufferClusteringBound.inclusiveStartOf(three),
                                       BufferClusteringBound.inclusiveEndOf(five));
        cases.put("range tombstone boundary opening with the time", time ->
            PartitionUpdate.simpleBuilder(metadata, 1)
                           .addRangeTombstone(new RangeTombstone(oneToThree, DeletionTime.build(1000, cap)))
                           .addRangeTombstone(new RangeTombstone(threeToFive, DeletionTime.build(2000, time)))
                           .build());
        return cases;
    }

    /**
     * A partition large enough for the row index blocks of {@code Index.db} ({@code IndexInfo}) is written at me with
     * several of them, read back through them (slices, both orders), and holds the same rows when rewritten at nb. A
     * round trip through this software only: no partition of the DSE 5.1.51 fixtures is large enough for a row index
     * block, so the bytes of the blocks are not compared with DSE's; a DSE 5.1.51 node reading them is left to the lab.
     */
    @Test
    public void aWidePartitionIsWrittenWithItsRowIndex() throws Throwable
    {
        int columnIndexSize = DatabaseDescriptor.getColumnIndexSizeInKiB();
        DatabaseDescriptor.setColumnIndexSizeInKiB(1);
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
            String value = "x".repeat(100);
            for (int ck = 0; ck < 500; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", ck, value + ck);
            flush();
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            BigTableReader me = (BigTableReader) cfs.getLiveSSTables().iterator().next();
            assertWrittenForDse51(me);
            DecoratedKey key = cfs.decorateKey(Int32Type.instance.decompose(0));
            RowIndexEntry entry = me.getRowIndexEntry(key, SSTableReader.Operator.EQ);
            assertThat(entry.blockCount()).isGreaterThan(10);

            assertRowCount(execute("SELECT * FROM %s WHERE pk = 0"), 500);
            assertRows(execute("SELECT ck FROM %s WHERE pk = 0 AND ck >= 250 AND ck < 253"),
                       row(250), row(251), row(252));
            assertRows(execute("SELECT ck FROM %s WHERE pk = 0 AND ck >= 250 AND ck < 253 ORDER BY ck DESC"),
                       row(252), row(251), row(250));

            Path dir = temporaryFolder.newFolder(KEYSPACE, cfs.name).toPath();
            Descriptor nbDescriptor = new Descriptor(BigFormat.getInstance().getVersion("nb"), new File(dir), KEYSPACE,
                                                     cfs.name, new SequenceBasedSSTableId(1));
            rewrite(cfs, me, nbDescriptor, 1);
            SSTableReader nb = SSTableReader.open(cfs, nbDescriptor, cfs.metadata);
            try
            {
                assertThat(contentOf(nb)).isEqualTo(contentOf(me));
            }
            finally
            {
                nb.selfRef().release();
            }
        }
        finally
        {
            DatabaseDescriptor.setColumnIndexSizeInKiB(columnIndexSize);
        }
    }

    /**
     * A writer of big me refuses a pending repair session (and with it a transient sstable, which only an sstable
     * pending repair can be), which its version cannot hold and the mode refuses before it gets there.
     */
    @Test
    public void aMeWriterRefusesAPendingRepair() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Path dir = temporaryFolder.newFolder(KEYSPACE, cfs.name).toPath();
        Descriptor descriptor = new Descriptor(BigFormat.getInstance().getLatestVersion(), new File(dir), KEYSPACE,
                                               cfs.name, new SequenceBasedSSTableId(1));
        for (boolean transientSSTable : new boolean[]{ false, true })
        {
            try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
            {
                MetadataCollector collector = new MetadataCollector(cfs.metadata().comparator);
                SerializationHeader header = SerializationHeader.makeWithoutStats(cfs.metadata());
                SSTableWriter.Builder<?, ?> builder = descriptor.getFormat().getWriterFactory().builder(descriptor);
                builder.setKeyCount(1)
                       .setTableMetadataRef(cfs.metadata)
                       .setMetadataCollector(collector)
                       .setSerializationHeader(header)
                       .setPendingRepair(TimeUUID.Generator.nextTimeUUID())
                       .setTransientSSTable(transientSSTable)
                       .addDefaultComponents(cfs.indexManager.listIndexGroups())
                       .setSecondaryIndexGroups(cfs.indexManager.listIndexGroups());
                assertThatThrownBy(() -> builder.build(txn, cfs))
                .as("transient %s", transientSSTable)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageStartingWith("sstable version me cannot hold the pending repair session ");
            }
        }
    }

    /**
     * A stream of a part of a bti sstable (one a node outside the mode writes) is written here at me, through the
     * reader of a compressed sstable and that of an uncompressed one, and the start check takes what it wrote.
     */
    @Test
    public void aPartialStreamOfABtiSSTableIsWrittenAtMe() throws Throwable
    {
        boolean streamEntireSSTables = DatabaseDescriptor.streamEntireSSTables();
        DatabaseDescriptor.setStreamEntireSSTables(false);
        try
        {
            for (String options : List.of(LZ4_64K, " WITH compression = {'enabled': false}"))
            {
                createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))" + options);
                ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
                cfs.disableAutoCompaction();
                for (int pk = 0; pk < 4; pk++)
                    for (int ck = 0; ck < 2; ck++)
                        execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, "v" + ck);
                flush();
                SSTableReader flushed = cfs.getLiveSSTables().iterator().next();
                Descriptor bti = cfs.newSSTableDescriptor(new File(temporaryFolder.newFolder()),
                                                          BtiFormat.getInstance().getLatestVersion());
                rewrite(cfs, flushed, bti, 4);
                SSTableReader source = SSTableReader.open(cfs, bti, cfs.metadata);
                try
                {
                    assertThat(source.compression).as(options).isEqualTo(options.equals(LZ4_64K));
                    streamToThisNode(cfs, source, false);
                }
                finally
                {
                    source.selfRef().release();
                    deleteComponents(bti);
                }

                SSTableReader received = Iterables.getOnlyElement(cfs.getLiveSSTables().stream()
                                                                     .filter(s -> !s.equals(flushed))
                                                                     .collect(Collectors.toList()));
                assertThat(received.descriptor.version.version).as(options).isEqualTo("me");
                assertThat(contentOf(received)).as(options).isEqualTo(contentOf(flushed));
            }
            DseStartupChecks.checkDseArtefacts.execute(new StartupChecksOptions());
        }
        finally
        {
            DatabaseDescriptor.setStreamEntireSSTables(streamEntireSSTables);
        }
    }

    /**
     * A stream of a whole bti sstable, from a node outside the mode, is refused with an error that fails the stream:
     * it would be written as bti, which DSE 5.1 does not read. Nothing is received, and the start check still passes.
     * Without the mode it is received. A node in the mode sends no whole sstable.
     */
    @Test
    public void anEntireSSTableStreamOfABtiSSTableIsRefused() throws Throwable
    {
        StorageCompatibilityMode modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        boolean streamEntireSSTables = DatabaseDescriptor.streamEntireSSTables();
        DatabaseDescriptor.setStreamEntireSSTables(true);
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))" + LZ4_64K);
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.disableAutoCompaction();
            for (int pk = 0; pk < 4; pk++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, 0, "v");
            flush();
            SSTableReader flushed = cfs.getLiveSSTables().iterator().next();
            Version btiVersion = BtiFormat.getInstance().getLatestVersion();
            Descriptor bti = cfs.newSSTableDescriptor(new File(temporaryFolder.newFolder()), btiVersion);
            rewrite(cfs, flushed, bti, 4);
            SSTableReader source = SSTableReader.open(cfs, bti, cfs.metadata);
            String what = "entire-sstable streams of sstables DSE 5.1 does not read";
            long before = DseCompatRefusals.count(what);
            try
            {
                assertThatThrownBy(() -> streamToThisNode(cfs, source, true))
                .isInstanceOf(IOException.class)
                .hasMessage("storage_compatibility_mode DSE_5_1 refuses " + what + ": DSE could not read what it " +
                            "writes after a rollback; found: " + btiVersion.toFormatAndVersionString() + " from " +
                            FBUtilities.getBroadcastAddressAndPort() + "; set stream_entire_sstables: false on the " +
                            "nodes outside the mode");
                assertThat(DseCompatRefusals.count(what)).isEqualTo(before + 1);
                assertThat(cfs.getLiveSSTables()).containsExactly(flushed);
                DseStartupChecks.checkDseArtefacts.execute(new StartupChecksOptions());
                assertThat(sendsWhole(source)).isFalse();

                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
                assertThat(sendsWhole(source)).isTrue();
                streamToThisNode(cfs, source, true);
                assertThat(cfs.getLiveSSTables()).hasSize(2)
                                                 .anyMatch(s -> s.descriptor.version.equals(btiVersion));
            }
            finally
            {
                DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
                source.selfRef().release();
                deleteComponents(bti);
                // the received bti sstable, which the start in the mode refuses
                cfs.truncateBlocking();
            }
        }
        finally
        {
            DatabaseDescriptor.setStreamEntireSSTables(streamEntireSSTables);
        }
    }

    /** Whether this node would send {@code source} whole, in a stream of every partition. */
    private static boolean sendsWhole(SSTableReader source)
    {
        Token min = source.getPartitioner().getMinimumToken();
        List<Range<Token>> ranges = Range.normalize(List.of(new Range<>(min, min)));
        Ref<SSTableReader> ref = source.ref();
        try
        {
            return new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, ref, source.getPositionsForRanges(ranges),
                                             ranges, source.estimatedKeys()).computeShouldStreamEntireSSTables();
        }
        finally
        {
            ref.release();
        }
    }

    private static void assertWrittenForDse51(SSTableReader sstable)
    {
        assertThat(sstable.descriptor.version.version).isEqualTo("me");
        assertThat(sstable.descriptor.id).isInstanceOf(SequenceBasedSSTableId.class);
        StatsMetadata stats = sstable.getSSTableMetadata();
        assertThat(stats.pendingRepair).isEqualTo(ActiveRepairService.NO_PENDING_REPAIR);
        assertThat(stats.isTransient).isFalse();
        // the components DSE 5.1 writes
        Set<Component> expected = new HashSet<>(COMPONENTS);
        expected.add(Components.TOC);
        assertThat(sstable.components()).containsExactlyInAnyOrderElementsOf(expected);
    }

    /**
     * Rewrites the sstable DSE 5.1.51 wrote for {@code table} from the rows this software reads in it, with a writer of
     * the version the node writes, the host id and the commit log intervals of DSE's statistics, and compares every
     * component with DSE's.
     */
    private void assertSameAsDse51(String table, int partitions) throws Throwable
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(KS, table);
        Path fixture = DseFixtures.dse51().tableDirectory(DseFixtures.dse51().userSSTables().resolve(KS), table);
        Path work = temporaryFolder.newFolder().toPath();
        try
        {
            Path in = Files.createDirectories(work.resolve("in").resolve(KS).resolve(fixture.getFileName()));
            Path out = Files.createDirectories(work.resolve("out").resolve(KS).resolve(fixture.getFileName()));
            for (Path file : DseFixtures.dse51().sstableComponents(fixture))
                if (!file.getFileName().toString().contains("-SI_"))
                    Files.copy(file, in.resolve(file.getFileName()));
            Descriptor dseDescriptor = Descriptor.fromFile(new File(in.resolve("me-1-big-Data.db")));
            Descriptor ours = new Descriptor(BigFormat.getInstance().getLatestVersion(), new File(out), KS, table,
                                             new SequenceBasedSSTableId(1));
            SSTableReader dse = SSTableReader.open(cfs, dseDescriptor, cfs.metadata);
            try
            {
                assertThat(partitionsOf(dse)).as(table).isEqualTo(partitions);
                rewrite(cfs, dse, ours, partitions);
            }
            finally
            {
                dse.selfRef().release();
            }

            boolean nativeLz4 = nativeLz4();
            for (Component component : COMPONENTS)
            {
                if (!nativeLz4 && OF_THE_COMPRESSED_BYTES.contains(component))
                    continue;
                assertThat(ours.fileFor(component).toPath())
                .as("%s %s", table, component.name)
                .hasSameBinaryContentAs(dseDescriptor.fileFor(component).toPath());
            }
            // the TOC lists the same components, in another order
            assertThat(Files.readAllLines(ours.fileFor(Components.TOC).toPath()))
            .containsExactlyInAnyOrderElementsOf(Files.readAllLines(dseDescriptor.fileFor(Components.TOC).toPath()));

            // read back by this software, the rewritten sstable holds the rows DSE's does
            SSTableReader rewritten = SSTableReader.open(cfs, ours, cfs.metadata);
            SSTableReader original = SSTableReader.open(cfs, dseDescriptor, cfs.metadata);
            try
            {
                assertThat(contentOf(rewritten)).isEqualTo(contentOf(original));
            }
            finally
            {
                rewritten.selfRef().release();
                original.selfRef().release();
            }
        }
        finally
        {
            FileUtils.deleteRecursive(new File(work));
        }
    }

    /**
     * Writes {@code update}, one partition, in an sstable of {@code ours}, as {@link DseStreamTestUtil#rewrite}
     * writes.
     */
    private static void write(ColumnFamilyStore cfs, Descriptor ours, PartitionUpdate update)
    {
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
        {
            SerializationHeader header = new SerializationHeader(true, cfs.metadata(), update.columns(),
                                                                 EncodingStats.NO_STATS);
            try (SSTableWriter writer = ours.getFormat().getWriterFactory().builder(ours)
                                            .setKeyCount(1)
                                            .setTableMetadataRef(cfs.metadata)
                                            .setMetadataCollector(new MetadataCollector(cfs.metadata().comparator))
                                            .setSerializationHeader(header)
                                            .addDefaultComponents(cfs.indexManager.listIndexGroups())
                                            .setSecondaryIndexGroups(cfs.indexManager.listIndexGroups())
                                            .build(txn, cfs);
                 UnfilteredRowIterator partition = update.unfilteredIterator())
            {
                writer.append(partition);
                writer.prepareToCommit();
                txn.prepareToCommit();
                Throwables.maybeFail(writer.commit(txn.commit(null)));
            }
        }
    }

    private static int partitionsOf(SSTableReader sstable)
    {
        int partitions = 0;
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    partitions++;
                }
            }
        }
        return partitions;
    }
}
