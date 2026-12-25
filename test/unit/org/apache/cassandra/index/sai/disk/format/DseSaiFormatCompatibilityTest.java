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

package org.apache.cassandra.index.sai.disk.format;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.index.sai.disk.v1.bitpack.NumericValuesMeta;
import org.apache.cassandra.index.sai.disk.v2.sortedterms.SortedTermsMeta;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;

import static org.apache.cassandra.config.DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The SAI on-disk formats of DSE 6.8 ({@code aa}) and DSE 6.9 ({@code ca}), which a node upgraded from DSE writes
 * in {@code storage_compatibility_mode} {@code DSE_6_8} or {@code DSE_6_9}, against the index files DSE
 * wrote: the {@code <version>-t} fixtures of {@link DseFixtures#sstableDirectory}, the collection table
 * {@code test_ks.t} and its index {@code t_v_sai} on {@code v text}.
 * <p>
 * Reading: the fixture sstable is placed in the table directory and opened the way a node opens the sstables it
 * finds at start, then the index is registered the way the table registers it at start; the index must serve DSE's
 * files as they are, without building anything, at the version of the DSE release and at the default one.
 * <p>
 * Writing: at the version of the DSE release, this tree writes the rows of the fixture and flushes; its index files
 * must carry the components, file names, headers, footers and decoded metadata of DSE's files of the same version, and
 * answer the same queries. Their postings differ from DSE's in two known ways, asserted as such: an {@code aa} flush
 * writes one posting per term and partition ({@link #assertAaPostings}), and DSE's {@code ca} files keep a posting for
 * a cell deleted after it was indexed ({@link #assertCaPostings}). An index build and a compaction of the same rows
 * write one posting per row and DSE's components and metadata, but for what their keys and postings decide.
 * <p>
 * Only that text index is compared: the fixtures hold no numeric index written by DSE.
 * <p>
 * Verifying: DSE 6.8 can write a TermsData footer checksum that is not the CRC32 of the file
 * ({@link DseFixtures#dse68LongTermsSSTableDirectory}); DSE 6.9 writes the terms of the same rows with their CRC32
 * ({@link DseFixtures#dse69LongTermsSSTableDirectory}).
 * <p>
 * The node is not run in DSE 6 compatibility mode: the SAI version is the one the storage mode of the release of the
 * fixture selects, set with {@link SAIUtil#setCurrentVersion}, the trie version {@code bb} that the mode sets is set by
 * {@link #TRIE_VERSION}, and the sstables flushed here keep the identifiers of the test configuration, not the numeric
 * generations of the mode; SAI file names are compared without the sstable's own prefix. Of the SAI code only the
 * default version selector reads the storage mode, which the node of the test does not run in.
 * <p>
 * Whether DSE reads the files this tree writes needs a DSE binary and is not tested here.
 */
public class DseSaiFormatCompatibilityTest extends CQLTester
{
    private static final String KEYSPACE_NAME = "test_ks";
    private static final String TABLE_NAME = "t";
    private static final String INDEX_NAME = "t_v_sai";
    /**
     * The table and index of {@link DseFixtures#dse68LongTermsSSTableDirectory}, whose {@code v} is {@link #longTerm}.
     */
    private static final String LONG_TERMS_TABLE = "t100";
    private static final String LONG_TERMS_INDEX = "t100_v_idx";
    private static final int LONG_TERMS_ROWS = 100;
    /** A table of {@link #LONG_TERMS_ROWS} rows with a numeric index, whose {@code v} is {@code k}. */
    private static final String NUMERIC_TABLE = "t_numeric";
    private static final String NUMERIC_INDEX = "t_numeric_v_idx";

    /**
     * The trie index version a node in DSE 6 compatibility mode writes, {@code bb} as DSE 6 does, set before the
     * sstable formats load in {@link #setUpClass()}: the primary keys of a {@code ca} index are encoded at the
     * byte-comparable version of their sstable.
     */
    private static final WithProperties TRIE_VERSION =
        new WithProperties().set(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION,
                                 DSE_6_TRIE_INDEX_FORMAT_VERSION);

    /**
     * The SAI version a node writes from the storage mode UPGRADING on: the default of cassandra.sai.latest.version.
     * In the other modes before 5 it writes ec, which HCD 1.2 reads.
     */
    private static final Version DEFAULT_SAI_VERSION =
        Version.parse(CassandraRelevantProperties.SAI_CURRENT_VERSION.getDefaultValue());

    /** The header SAI writes at the start of each component file but the completion markers: magic and version. */
    private static final int HEADER_LENGTH = SAICodecUtils.headerSize();
    /** The footer SAI writes at the end of the same files: magic, algorithm id, then an 8-byte checksum. */
    private static final int FOOTER_LENGTH = CodecUtil.footerLength();
    /** The checksum ends the footer, after the magic and the algorithm id, two ints. */
    private static final int FOOTER_CHECKSUM_LENGTH = FOOTER_LENGTH - 2 * Integer.BYTES;

    /** The prefix of the file names of the fixture sstables. */
    private static final String FIXTURE_PREFIX = "bb-1-bti-";
    /** The columns of the fixture table. */
    private static final List<String> COLUMNS = List.of("id", "ck", "fu", "l", "m", "n", "s", "tp", "u", "v");
    /** The highest {@code k} of the values {@code 'val<k>'} of either fixture. */
    private static final int MAX_VALUE = 202;

    /**
     * The facts that follow from the postings, compared through them instead: the root, offset and length of the
     * terms and postings in their files, and, for {@code aa}, the row count and the row id bounds, and so the max key:
     * this tree's last posting is the one kept at the static row of partition 3, the last partition in token order
     * ({@link #assertAaPostings}).
     */
    private static final Set<String> CA_RELAXED = Set.of(".componentLayout");
    private static final Set<String> AA_RELAXED = Set.of(".componentLayout", ".numRows", ".minSSTableRowId",
                                                         ".maxSSTableRowId", ".maxKey");
    /**
     * The facts of an index build that follow from its extra per-sstable key, partition 1, and from the stale posting
     * DSE's flush keeps ({@link #rebuildWritesOnePostingPerRow}): the per-sstable keys and their counts, the sizes and
     * offsets of the per-sstable components, the row count and row id bounds, the root, offset and length of the
     * terms and postings; and the min term, which DSE's flush took from {@code 'val1'} of partition 1 before its
     * deletion, and the row id offset of the segment, which starts at the first row holding a value where DSE's flush
     * starts at row id 0; and the stored max partition key: DSE's flush stores partition 3, whose regular rows were
     * deleted, where a build stores the partition of its last posting.
     */
    private static final Set<String> BUILD_RELAXED = Set.of("primaryKeys", ".count", ".valueCount", ".blockMetaOffset",
                                                            ".trieFP", ".componentLayout", ".numRows",
                                                            ".segmentRowIdOffset", ".maxSSTableRowId", ".minTerm",
                                                            ".storedMaxKey");
    /**
     * The facts of a compaction that follow from the stale posting DSE's flush keeps, from where the segment starts
     * and from its last posting, as for a build ({@link #BUILD_RELAXED}); a compaction writes no key for partition 1.
     */
    private static final Set<String> COMPACTION_RELAXED = Set.of(".componentLayout", ".numRows", ".segmentRowIdOffset",
                                                                 ".minTerm", ".storedMaxKey");

    /** The SAI components a flush of this tree writes byte for byte as DSE did, by version. */
    private static final Map<Version, SortedSet<String>> IDENTICAL =
        Map.of(Version.AA, new TreeSet<>(List.of("SAI_GroupComplete.db", "SAI_GroupMeta.db", "SAI_TokenValues.db",
                                                 "SAI_t_v_sai_ColumnComplete.db")),
               Version.CA, new TreeSet<>(List.of("SAI+ca+GroupComplete.db", "SAI+ca+GroupMeta.db",
                                                 "SAI+ca+PrimaryKeyBlockOffsets.db", "SAI+ca+PrimaryKeyBlocks.db",
                                                 "SAI+ca+PrimaryKeyTrie.db", "SAI+ca+TokenValues.db",
                                                 "SAI+ca+t_v_sai+ColumnComplete.db")));

    private static final String EQ = "SELECT id, ck FROM test_ks.t WHERE v = ?";
    private static final String IN = "SELECT id, ck FROM test_ks.t WHERE v IN ('val4', 'val50', 'val3', 'val6', " +
                                     "'val200')";
    private static final String OR = "SELECT id, ck FROM test_ks.t WHERE v = 'val9' OR v = 'val8' OR v = 'val1'";

    /**
     * Hides {@link CQLTester#setUpClass()}, so that the trie version that {@link #TRIE_VERSION} sets when this class is
     * initialised is checked before the server starts, and the version the server writes after.
     */
    @BeforeClass
    public static void setUpClass()
    {
        assertThat(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION.getString())
        .isEqualTo(DSE_6_TRIE_INDEX_FORMAT_VERSION);
        CQLTester.setUpClass();
        assertThat(BtiFormat.getInstance().getLatestVersion().version).isEqualTo(DSE_6_TRIE_INDEX_FORMAT_VERSION);
    }

    @AfterClass
    public static void restoreTrieVersion()
    {
        TRIE_VERSION.close();
    }

    @Before
    public void countIndexBuilds() throws Throwable
    {
        Injections.inject(SAIUtil.INDEX_BUILD_COUNTER);
        SAIUtil.INDEX_BUILD_COUNTER.reset();
    }

    @After
    public void removeInjections()
    {
        Injections.deleteAll();
    }

    @After
    public void dropFixtureKeyspace()
    {
        schemaChange("DROP KEYSPACE IF EXISTS " + KEYSPACE_NAME);
        SAIUtil.resetCurrentVersion();
    }

    /**
     * At the version of the DSE release, DSE's files are served as they are, without a build; then a rebuild of the
     * index, which the build counter must see, writes it at DSE's version again
     * ({@link #rebuildWritesOnePostingPerRow}).
     */
    @Test
    public void readsDse68IndexWithoutRebuildThenRebuilds() throws Throwable
    {
        readsAtTheReleaseVersionThenRebuilds(DseVersion.DSE_6_8_65);
    }

    @Test
    public void readsDse69IndexWithoutRebuildThenRebuilds() throws Throwable
    {
        readsAtTheReleaseVersionThenRebuilds(DseVersion.DSE_6_9_26);
    }

    private void readsAtTheReleaseVersionThenRebuilds(DseVersion fixture) throws Throwable
    {
        ColumnFamilyStore cfs = readsDseIndexWithoutRebuild(fixture, releaseVersionOf(fixture));
        SSTableReader dseSSTable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        IndexFiles dse = describe(cfs, dseSSTable);
        rebuildWritesOnePostingPerRow(cfs, fixture, dseSSTable, dse);
    }

    /**
     * From UPGRADING on the node writes {@link #DEFAULT_SAI_VERSION}, but it reads each sstable's index at the version
     * its file names carry: DSE's files are served as they are, and a flush adds an sstable with an index at the
     * default version. A rebuild of the index of DSE's sstable writes it at DSE's version again.
     */
    @Test
    public void readsDse68IndexAtTheDefaultVersion() throws Throwable
    {
        readsDseIndexAtTheDefaultVersion(DseVersion.DSE_6_8_65);
    }

    @Test
    public void readsDse69IndexAtTheDefaultVersion() throws Throwable
    {
        readsDseIndexAtTheDefaultVersion(DseVersion.DSE_6_9_26);
    }

    /**
     * The start validates the checksums of the per-sstable components of DSE's files (of the per-index ones, the
     * header and footer, and the checksum of the metadata only): a corrupt one is not served, and the index of the
     * sstable is built again, at DSE's version.
     */
    @Test
    public void rebuildsCorruptDse68IndexAtStart() throws Throwable
    {
        rebuildsCorruptDseIndexAtStart(DseVersion.DSE_6_8_65);
    }

    @Test
    public void rebuildsCorruptDse69IndexAtStart() throws Throwable
    {
        rebuildsCorruptDseIndexAtStart(DseVersion.DSE_6_9_26);
    }

    @Test
    public void writesDse68IndexFormat() throws Throwable
    {
        writesDseIndexFormat(DseVersion.DSE_6_8_65);
    }

    @Test
    public void writesDse69IndexFormat() throws Throwable
    {
        writesDseIndexFormat(DseVersion.DSE_6_9_26);
    }

    /**
     * {@code nodetool verify} without {@code --quick} checks only the structure of the {@code aa} terms, whose checksum
     * DSE 6.8 can write wrong: DSE's files are kept as they are and served without a build. The checksums of the other
     * components are still checked.
     */
    @Test
    public void verifiesDse68LongTerms() throws Throwable
    {
        Path fixture = DseFixtures.dse68LongTermsSSTableDirectory();
        byte[] terms = Files.readAllBytes(fixture.resolve(FIXTURE_PREFIX + "SAI_" + LONG_TERMS_INDEX +
                                                          "_TermsData.db"));
        assertThat(footerChecksum(terms)).isEqualTo(0x84dabb94L);
        assertThat(crc32BeforeFooter(terms)).isEqualTo(0xfbc37e2bL);

        ColumnFamilyStore cfs = verifiesLongTerms(fixture);

        // one byte of the postings, between the header and the footer, so that only the checksum tells
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        flipMiddleByte(cfs.getDirectories().getDirectoryForNewSSTables().toPath()
                          .resolve(FIXTURE_PREFIX + "SAI_" + LONG_TERMS_INDEX + "_PostingLists.db"));
        assertThatThrownBy(() -> verify(cfs, sstable)).hasRootCauseInstanceOf(CorruptIndexException.class);
    }

    /**
     * Without segment compaction ({@code enable_segment_compaction: false}) DSE 6.8 appends each segment of a
     * component to its file with a header and a footer whose checksum covers that segment only: verify accepts such
     * a file, whose segments the index metadata lists ({@link #withDse68ComponentOfSeveralSegments}), for the postings
     * of a literal index and the tree and postings of a numeric one.
     */
    @Test
    public void verifiesDse68ComponentsOfSeveralSegments() throws Throwable
    {
        for (SegmentedComponent component : SegmentedComponent.values())
        {
            ColumnFamilyStore cfs = component.createSchema(this);
            withDse68ComponentOfSeveralSegments(cfs, component);

            verify(cfs, Iterables.getOnlyElement(cfs.getLiveSSTables()));
            for (int k = 0; k < LONG_TERMS_ROWS; k++)
                assertRows(execute("SELECT k FROM test_ks." + component.table + " WHERE v = ?", component.value(k)),
                           row(k));
            schemaChange("DROP KEYSPACE " + KEYSPACE_NAME);
        }
    }

    /** A segment of such a file whose bytes do not match its own checksum fails verify. */
    @Test
    public void verifyRefusesACorruptSegmentOfADse68Component() throws Throwable
    {
        for (SegmentedComponent component : SegmentedComponent.values())
        {
            ColumnFamilyStore cfs = component.createSchema(this);
            List<SegmentMetadata.ComponentMetadata> slices = withDse68ComponentOfSeveralSegments(cfs, component);
            SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

            // one byte of the first segment, between its header and its footer
            Path file = componentFile(cfs, sstable, component);
            byte[] corrupt = Files.readAllBytes(file);
            corrupt[(int) (slices.get(0).offset + slices.get(0).length / 2)] ^= 0x01;
            Files.write(file, corrupt);
            assertThatThrownBy(() -> verify(cfs, sstable)).as(component.name())
                                                          .hasRootCauseInstanceOf(CorruptIndexException.class);
            schemaChange("DROP KEYSPACE " + KEYSPACE_NAME);
        }
    }

    /** Bytes after the segments of such postings, which no segment of the metadata lists, fail verify. */
    @Test
    public void verifyRefusesDse68PostingsWithBytesOfNoSegment() throws Throwable
    {
        ColumnFamilyStore cfs = createLongTermsSchema();
        List<SegmentMetadata.ComponentMetadata> slices =
            withDse68ComponentOfSeveralSegments(cfs, SegmentedComponent.LITERAL_POSTINGS);
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        // a copy of the last segment, itself valid
        Path postings = componentFile(cfs, sstable, SegmentedComponent.LITERAL_POSTINGS);
        SegmentMetadata.ComponentMetadata last = slices.get(slices.size() - 1);
        byte[] bytes = Files.readAllBytes(postings);
        Files.write(postings, Arrays.copyOfRange(bytes, (int) last.offset, (int) (last.offset + last.length)),
                    StandardOpenOption.APPEND);
        assertThatThrownBy(() -> verify(cfs, sstable)).hasRootCauseInstanceOf(CorruptIndexException.class);
    }

    /**
     * The metadata of such postings, the length of its first entry corrupt, fails verify on its checksum: it is not
     * parsed to look for the segments.
     */
    @Test
    public void verifyRefusesACorruptMetadataOfDse68PostingsWithoutParsingIt() throws Throwable
    {
        ColumnFamilyStore cfs = createLongTermsSchema();
        withDse68ComponentOfSeveralSegments(cfs, SegmentedComponent.LITERAL_POSTINGS);
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        IndexContext context = index(cfs, LONG_TERMS_INDEX).getIndexContext();
        IndexComponents.ForRead perIndex = IndexDescriptor.load(sstable, Set.of(context)).perIndexComponents(context);
        IndexComponent.ForRead metadata = perIndex.get(perIndex.metadataComponent());
        Path file = metadata.file().toPath();
        byte[] bytes = Files.readAllBytes(file);
        // the header, the number of entries, the name of the first one (its length a vint of one byte), its length
        int nameLength = bytes[HEADER_LENGTH + Integer.BYTES];
        assertThat(nameLength).isBetween(1, 127);
        ByteBuffer.wrap(bytes).order(metadata.byteOrder()).putInt(HEADER_LENGTH + Integer.BYTES + 1 + nameLength, -1);
        Files.write(file, bytes);
        assertThatThrownBy(() -> verify(cfs, sstable)).hasRootCauseInstanceOf(CorruptIndexException.class);
    }

    /** Such postings without their metadata are invalid. */
    @Test
    public void dse68PostingsWithoutTheirMetadataAreInvalid() throws Throwable
    {
        ColumnFamilyStore cfs = createLongTermsSchema();
        withDse68ComponentOfSeveralSegments(cfs, SegmentedComponent.LITERAL_POSTINGS);
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        IndexContext context = index(cfs, LONG_TERMS_INDEX).getIndexContext();
        IndexComponents.ForRead perIndex = IndexDescriptor.load(sstable, Set.of(context)).perIndexComponents(context);
        Path file = perIndex.get(perIndex.metadataComponent()).file().toPath();
        byte[] bytes = Files.readAllBytes(file);
        Files.delete(file);
        assertThat(IndexDescriptor.load(sstable, Set.of(context)).perIndexComponents(context).isValid(true)).isFalse();
        Files.write(file, bytes);
    }

    /** A per-index component that DSE 6.8 writes in segments, with the index and table it is taken from. */
    private enum SegmentedComponent
    {
        LITERAL_POSTINGS(LONG_TERMS_TABLE, LONG_TERMS_INDEX, IndexComponentType.POSTING_LISTS),
        NUMERIC_TREE(NUMERIC_TABLE, NUMERIC_INDEX, IndexComponentType.KD_TREE),
        NUMERIC_TREE_POSTINGS(NUMERIC_TABLE, NUMERIC_INDEX, IndexComponentType.KD_TREE_POSTING_LISTS);

        final String table;
        final String index;
        final IndexComponentType type;

        SegmentedComponent(String table, String index, IndexComponentType type)
        {
            this.table = table;
            this.index = index;
            this.type = type;
        }

        ColumnFamilyStore createSchema(DseSaiFormatCompatibilityTest test)
        {
            return table.equals(LONG_TERMS_TABLE) ? test.createLongTermsSchema() : test.createNumericSchema();
        }

        Object value(int k) throws NoSuchAlgorithmException
        {
            return table.equals(LONG_TERMS_TABLE) ? longTerm(k) : k;
        }
    }

    /**
     * Writes {@link #LONG_TERMS_ROWS} rows in the table of {@code component} at {@code aa}, in one sstable whose index
     * has several segments, then gives the footer of each segment of the component the checksum DSE 6.8 writes, that
     * of the segment only.
     *
     * @return the slices of the component, one per segment
     */
    private List<SegmentMetadata.ComponentMetadata> withDse68ComponentOfSeveralSegments(ColumnFamilyStore cfs,
                                                                                       SegmentedComponent component)
    throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.AA);
        for (int k = 0; k < LONG_TERMS_ROWS; k++)
            execute("INSERT INTO test_ks." + component.table + " (k, v) VALUES (?, ?)", k, component.value(k));
        flush(KEYSPACE_NAME, component.table);
        // the compaction's index build starts a segment every 10 rows
        long lastValidSegmentRowId = SegmentBuilder.updateLastValidSegmentRowId(9);
        try
        {
            cfs.forceMajorCompaction();
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(lastValidSegmentRowId);
        }
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        IndexContext context = index(cfs, component.index).getIndexContext();
        IndexComponents.ForRead perIndex = IndexDescriptor.load(sstable, Set.of(context)).perIndexComponents(context);
        assertThat(perIndex.version()).isEqualTo(Version.AA);
        List<SegmentMetadata.ComponentMetadata> slices = new ArrayList<>();
        MetadataSource metadata = MetadataSource.loadMetadata(perIndex);
        for (SegmentMetadata segment : SegmentMetadata.loadWithoutFullResolutionBounds(metadata, context))
            slices.add(segment.componentMetadatas.get(component.type));
        assertThat(slices).hasSize(LONG_TERMS_ROWS / 10);

        Path file = componentFile(cfs, sstable, component);
        byte[] bytes = Files.readAllBytes(file);
        for (SegmentMetadata.ComponentMetadata slice : slices)
        {
            CRC32 crc = new CRC32();
            crc.update(bytes, (int) slice.offset, (int) slice.length - Long.BYTES);
            ByteBuffer.wrap(bytes).putLong((int) (slice.offset + slice.length - Long.BYTES), crc.getValue());
        }
        assertThat(footerChecksum(bytes)).isNotEqualTo(crc32BeforeFooter(bytes));
        Files.write(file, bytes);
        return slices;
    }

    private Path componentFile(ColumnFamilyStore cfs, SSTableReader sstable, SegmentedComponent component)
    {
        IndexContext context = index(cfs, component.index).getIndexContext();
        return IndexDescriptor.load(sstable, Set.of(context)).perIndexComponents(context)
                              .get(component.type).file().toPath();
    }

    /** DSE 6.9 writes the {@code ca} terms of the same long values with their CRC32, which verify checks. */
    @Test
    public void verifiesDse69LongTerms() throws Throwable
    {
        Path fixture = DseFixtures.dse69LongTermsSSTableDirectory();
        byte[] terms = Files.readAllBytes(fixture.resolve(FIXTURE_PREFIX + "SAI+ca+" + LONG_TERMS_INDEX +
                                                          "+TermsData.db"));
        assertThat(footerChecksum(terms)).isEqualTo(crc32BeforeFooter(terms));

        ColumnFamilyStore cfs = verifiesLongTerms(fixture);

        // one byte of the terms, between the header and the footer, so that only the checksum tells
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        flipMiddleByte(cfs.getDirectories().getDirectoryForNewSSTables().toPath()
                          .resolve(FIXTURE_PREFIX + "SAI+ca+" + LONG_TERMS_INDEX + "+TermsData.db"));
        assertThatThrownBy(() -> verify(cfs, sstable)).hasRootCauseInstanceOf(CorruptIndexException.class);
    }

    /**
     * This tree writes the {@code aa} terms of the same long values with the bytes DSE 6.8 writes, but with their CRC32
     * as footer checksum.
     */
    @Test
    public void writesAaLongTermsWithTheirChecksum() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.AA);
        ColumnFamilyStore cfs = createLongTermsSchema();
        for (int k = 0; k < LONG_TERMS_ROWS; k++)
            execute("INSERT INTO test_ks." + LONG_TERMS_TABLE + " (k, v) VALUES (?, ?)", k, longTerm(k));
        flush(KEYSPACE_NAME, LONG_TERMS_TABLE);
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        IndexContext context = index(cfs, LONG_TERMS_INDEX).getIndexContext();
        IndexComponents.ForRead perIndex = IndexDescriptor.load(sstable, Set.of(context)).perIndexComponents(context);
        assertThat(perIndex.version()).isEqualTo(Version.AA);

        byte[] terms = Files.readAllBytes(perIndex.get(IndexComponentType.TERMS_DATA).file().toPath());
        assertThat(footerChecksum(terms)).isEqualTo(crc32BeforeFooter(terms));
        byte[] dse = Files.readAllBytes(DseFixtures.dse68LongTermsSSTableDirectory()
                                                   .resolve(FIXTURE_PREFIX + "SAI_" + LONG_TERMS_INDEX +
                                                            "_TermsData.db"));
        assertThat(Arrays.copyOf(terms, terms.length - Long.BYTES))
        .isEqualTo(Arrays.copyOf(dse, dse.length - Long.BYTES));
    }

    /**
     * Starts with the long terms sstable in {@code fixture}, verifies it without {@code --quick}, and checks that its
     * files are untouched, every row is served and no index was built.
     */
    private ColumnFamilyStore verifiesLongTerms(Path fixture) throws Throwable
    {
        Map<String, String> before = digests(fixture);
        List<Path> files;
        try (Stream<Path> s = Files.list(fixture))
        {
            files = s.sorted().collect(Collectors.toList());
        }
        ColumnFamilyStore cfs = startWithFiles(createLongTermsSchema(), LONG_TERMS_INDEX, files, directory -> {});
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        verify(cfs, sstable);
        assertThat(digests(cfs.getDirectories().getDirectoryForNewSSTables().toPath())).isEqualTo(before);
        for (int k = 0; k < LONG_TERMS_ROWS; k++)
            assertRows(execute("SELECT k FROM test_ks." + LONG_TERMS_TABLE + " WHERE v = ?", longTerm(k)), row(k));
        assertThat(SAIUtil.INDEX_BUILD_COUNTER.get()).as("index builds submitted").isZero();
        return cfs;
    }

    private static long footerChecksum(byte[] file)
    {
        return ByteBuffer.wrap(file, file.length - Long.BYTES, Long.BYTES).getLong();
    }

    private static long crc32BeforeFooter(byte[] file)
    {
        CRC32 crc = new CRC32();
        crc.update(file, 0, file.length - Long.BYTES);
        return crc.getValue();
    }

    private static void flipMiddleByte(Path file) throws IOException
    {
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length / 2] ^= 0x01;
        Files.write(file, bytes);
    }

    /** At the other versions verify still checks the checksum of the terms. */
    @Test
    public void verifyChecksTheTermsAtTheDefaultVersion() throws Throwable
    {
        SAIUtil.setCurrentVersion(DEFAULT_SAI_VERSION);
        ColumnFamilyStore cfs = createLongTermsSchema();
        for (int k = 0; k < LONG_TERMS_ROWS; k++)
            execute("INSERT INTO test_ks." + LONG_TERMS_TABLE + " (k, v) VALUES (?, ?)", k, longTerm(k));
        flush(KEYSPACE_NAME, LONG_TERMS_TABLE);
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        IndexContext context = index(cfs, LONG_TERMS_INDEX).getIndexContext();
        IndexComponents.ForRead perIndex = IndexDescriptor.load(sstable, Set.of(context)).perIndexComponents(context);
        assertThat(perIndex.version()).isEqualTo(DEFAULT_SAI_VERSION);
        verify(cfs, sstable);

        // one byte of the terms, between the header and the footer, so that only the checksum tells
        flipMiddleByte(perIndex.get(IndexComponentType.TERMS_DATA).file().toPath());
        assertThatThrownBy(() -> verify(cfs, sstable)).hasRootCauseInstanceOf(CorruptIndexException.class);
    }

    private void readsDseIndexAtTheDefaultVersion(DseVersion fixture) throws Throwable
    {
        Version dse = releaseVersionOf(fixture);
        assertThat(DEFAULT_SAI_VERSION).isNotEqualTo(dse);
        ColumnFamilyStore cfs = readsDseIndexWithoutRebuild(fixture, DEFAULT_SAI_VERSION);

        SSTableReader dseSSTable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        execute("INSERT INTO test_ks.t (id, ck, v) VALUES (101, 'ck1', 'val50')");
        flush(KEYSPACE_NAME, TABLE_NAME);
        SSTableReader flushed = Iterables.getOnlyElement(cfs.getLiveSSTables()
                                                            .stream()
                                                            .filter(s -> !s.descriptor.equals(dseSSTable.descriptor))
                                                            .collect(Collectors.toList()));
        IndexContext context = index(cfs).getIndexContext();
        assertThat(context.getView().getSSTableIndex(dseSSTable.descriptor).getVersion()).isEqualTo(dse);
        assertThat(context.getView().getSSTableIndex(flushed.descriptor).getVersion()).isEqualTo(DEFAULT_SAI_VERSION);
        assertThat(IndexDescriptor.load(flushed, Set.of(context)).perSSTableComponents().version())
        .isEqualTo(DEFAULT_SAI_VERSION);
        assertThat(saiFileNames(flushed.descriptor))
        .contains(DEFAULT_SAI_VERSION.fileNameFormatter()
                                     .format(IndexComponentType.GROUP_COMPLETION_MARKER, (String) null, 0));
        assertThat(saiFileNames(dseSSTable.descriptor))
        .isEqualTo(saiFileNames(DseFixtures.sstableDirectory(fixture), FIXTURE_PREFIX));
        List<List<Object>> val50 = new ArrayList<>(rowsOf(documentedRows(fixture), "val50"));
        val50.add(List.of(101, "ck1"));
        assertThat(rows(EQ, "val50")).containsExactlyInAnyOrderElementsOf(val50);
        assertThat(digests(dseSSTable.descriptor)).isEqualTo(fixtureSaiDigests(fixture));

        rebuildWritesOnePostingPerRow(cfs, fixture, dseSSTable, describe(cfs, dseSSTable));
        assertThat(context.getView().getSSTableIndex(flushed.descriptor).getVersion()).isEqualTo(DEFAULT_SAI_VERSION);
        assertThat(rows(EQ, "val50")).containsExactlyInAnyOrderElementsOf(val50);
    }

    private void rebuildsCorruptDseIndexAtStart(DseVersion fixture) throws Throwable
    {
        Version dse = releaseVersionOf(fixture);
        SAIUtil.setCurrentVersion(dse);
        String tokens = dse.fileNameFormatter().format(IndexComponentType.TOKEN_VALUES, (String) null, 0);
        Map<String, String> corrupt = new TreeMap<>();
        ColumnFamilyStore cfs = startWithFixture(fixture, directory -> {
            // one byte of the tokens, between the header and the footer, so that only the checksum tells
            Path file = directory.resolve(FIXTURE_PREFIX + tokens);
            byte[] bytes = Files.readAllBytes(file);
            assertThat(bytes.length / 2).isGreaterThanOrEqualTo(HEADER_LENGTH)
                                        .isLessThan(bytes.length - FOOTER_LENGTH);
            bytes[bytes.length / 2] ^= 0x01;
            Files.write(file, bytes);
            corrupt.putAll(digests(directory));
        });
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        assertThat(SAIUtil.INDEX_BUILD_COUNTER.get()).as("index builds submitted").isPositive();
        assertThat(index(cfs).getIndexContext().getView().getSSTableIndex(sstable.descriptor).getVersion())
        .isEqualTo(dse);
        Map<String, String> fixtureDigests = fixtureSaiDigests(fixture);
        assertThat(corrupt.get(FIXTURE_PREFIX + tokens)).isNotNull().isNotEqualTo(fixtureDigests.get(tokens));
        assertThat(digests(sstable.descriptor).get(tokens)).isNotNull()
                                                          .isNotEqualTo(corrupt.get(FIXTURE_PREFIX + tokens));
        assertBuiltFromTheData(cfs, fixture, sstable);
        assertFixtureRows(fixture);
    }

    /**
     * Places the fixture of {@code fixture} in an empty table, starts its index as a node start does with
     * {@code current} as the version the node writes, and checks that the index serves DSE's files without building
     * and answers the queries with the rows of the fixture.
     */
    private ColumnFamilyStore readsDseIndexWithoutRebuild(DseVersion fixture, Version current) throws Throwable
    {
        SAIUtil.setCurrentVersion(current);
        Version dse = releaseVersionOf(fixture);
        Map<String, String> before = digests(DseFixtures.sstableDirectory(fixture));

        ColumnFamilyStore cfs = startWithFixture(fixture);
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        assertThat(SAIUtil.INDEX_BUILD_COUNTER.get()).as("index builds submitted").isZero();
        StorageAttachedIndex index = index(cfs);
        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();
        SSTableIndex sstableIndex = index.getIndexContext().getView().getSSTableIndex(sstable.descriptor);
        assertThat(sstableIndex).as("index of " + sstable.descriptor).isNotNull();
        assertThat(sstableIndex.getVersion()).isEqualTo(dse);
        assertThat(sstableIndex.usedPerIndexComponents().version()).isEqualTo(dse);

        assertFixtureRows(fixture);

        // the files are DSE's, unchanged, and no other file was written
        assertThat(digests(cfs.getDirectories().getDirectoryForNewSSTables().toPath())).isEqualTo(before);
        return cfs;
    }

    /**
     * Rebuilds the index of the table, whose sstables include {@code dseSSTable}, the one of {@code fixture}, whose
     * index files DSE wrote, decoded as {@code dse}: the observables of the tests above see a build; the index of
     * DSE's sstable is built from its data ({@link #assertBuiltFromTheData}): the postings of DSE's files, by key, but
     * the stale one of (2, ck1), whose value was deleted after it was indexed (DSE keeps it in {@code ca},
     * {@link #assertCaPostings}, and in {@code aa}, where the flush of this tree keeps it too), and the per-sstable
     * keys of DSE's flush and partition 1; the other facts are DSE's ({@link #BUILD_RELAXED}).
     */
    private void rebuildWritesOnePostingPerRow(ColumnFamilyStore cfs,
                                               DseVersion fixture,
                                               SSTableReader dseSSTable,
                                               IndexFiles dse) throws Throwable
    {
        long buildsBefore = SAIUtil.INDEX_BUILD_COUNTER.get();
        cfs.indexManager.rebuildIndexesBlocking(Set.of(INDEX_NAME));
        assertThat(SAIUtil.INDEX_BUILD_COUNTER.get()).as("index builds submitted by a rebuild")
                                                     .isGreaterThan(buildsBefore);

        IndexFiles rebuilt = assertBuiltFromTheData(cfs, fixture, dseSSTable);
        Version version = releaseVersionOf(fixture);

        // the per-sstable keys of DSE's flush, and partition 1, so the per-sstable components are not DSE's bytes
        assertThat(dse.keys).doesNotContain("1");
        List<String> keys = new ArrayList<>(rebuilt.keys);
        assertThat(keys.remove("1")).isTrue();
        assertThat(keys).isEqualTo(dse.keys);

        // DSE's postings, by key, but the stale one
        Map<String, List<String>> dsePostings = keysOfPostings(dse);
        assertThat(dsePostings.remove("val3")).isEqualTo(List.of("2" + (version == Version.AA ? "" : ":ck1")));
        assertThat(keysOfPostings(rebuilt)).isEqualTo(dsePostings);

        assertThat(differences(strict(rebuilt.facts, BUILD_RELAXED), strict(dse.facts, BUILD_RELAXED)))
        .as("index files rebuilt at " + version + " against DSE's")
        .isEmpty();
    }

    /**
     * The index of {@code sstable}, the one of {@code fixture}, was built from its data: under DSE's file names, at
     * DSE's version, whatever the version the node writes for new sstables, with one posting for each live row
     * holding the value, counted by {@code numRows} (unlike a flush of {@code aa}, {@link #assertAaPostings}), and a
     * per-sstable key for partition 1, which only its deletion holds: on a table with static columns,
     * {@code StorageAttachedIndexBuilder} passes the static row of every partition to the writer, empty or not, while
     * a flush skips an empty static row.
     */
    private static IndexFiles assertBuiltFromTheData(ColumnFamilyStore cfs, DseVersion fixture, SSTableReader sstable)
    throws IOException
    {
        Version version = releaseVersionOf(fixture);
        assertThat(index(cfs).getIndexContext().getView().getSSTableIndex(sstable.descriptor).getVersion())
        .isEqualTo(version);
        assertThat(saiFileNames(sstable.descriptor)).isEqualTo(fixtureSaiDigests(fixture).keySet());
        IndexFiles built = describe(cfs, sstable);
        assertThat(built.facts.get("version")).isEqualTo(version.toString());
        assertThat(built.keys).contains("1");
        assertThat(keysOfPostings(built)).as("the keys of the postings of each term, after a build")
                                         .isEqualTo(livePostings(fixture));
        assertOnePostingPerRow(built);
        return built;
    }

    /** One posting for each live row of {@code fixture} holding a value: its key, by term, sorted. */
    private static Map<String, List<String>> livePostings(DseVersion fixture)
    {
        Version version = releaseVersionOf(fixture);
        Map<String, List<String>> live = new TreeMap<>();
        documentedRows(fixture).forEach((row, v) -> {
            if (v != null)
            {
                String key = version == Version.AA ? row.get(0).toString() : row.get(0) + ":" + row.get(1);
                live.computeIfAbsent(v, t -> new ArrayList<>()).add(key);
            }
        });
        live.values().forEach(rows -> rows.sort(null));
        return live;
    }

    /** The keys of the postings of each term of {@code files}, sorted. */
    private static Map<String, List<String>> keysOfPostings(IndexFiles files)
    {
        Map<String, List<String>> keys = new TreeMap<>();
        files.postings.forEach((term, list) -> keys.put(term, list.stream()
                                                                  .map(posting -> posting.key)
                                                                  .sorted()
                                                                  .collect(Collectors.toList())));
        return keys;
    }

    /**
     * Serves DSE's files of {@code fixture} and reads its rows; then writes the same rows at the SAI version of the
     * fixture's release, flushes, checks that both index files answer the same and compares them; then writes the rows
     * again, flushes, compacts the two sstables and compares the compacted index files with DSE's too.
     */
    private void writesDseIndexFormat(DseVersion fixture) throws Throwable
    {
        Version release = releaseVersionOf(fixture);
        SAIUtil.setCurrentVersion(release);
        ColumnFamilyStore dseCfs = startWithFixture(fixture);
        SSTableReader dseSSTable = Iterables.getOnlyElement(dseCfs.getLiveSSTables());
        assertThat(SAIUtil.INDEX_BUILD_COUNTER.get()).as("index builds submitted").isZero();
        assertThat(digests(dseSSTable.descriptor)).isEqualTo(fixtureSaiDigests(fixture));
        assertFixtureRows(fixture);
        IndexFiles dse = describe(dseCfs, dseSSTable);
        Map<String, String> dseDigests = digests(dseSSTable.descriptor);
        List<ByteBuffer[]> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT " + String.join(", ", COLUMNS) + " FROM test_ks.t"))
        {
            rows.add(COLUMNS.stream()
                            .map(c -> row.has(c) ? row.getBytes(c) : ByteBufferUtil.UNSET_BYTE_BUFFER)
                            .toArray(ByteBuffer[]::new));
        }

        dropFixtureKeyspace();
        SAIUtil.setCurrentVersion(release);
        ColumnFamilyStore cfs = createFixtureSchema();
        writeFixtureRows(rows);
        flush(KEYSPACE_NAME, TABLE_NAME);
        SSTableReader written = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertThat(written.descriptor.version.format.name()).isEqualTo(BtiFormat.NAME);
        assertThat(written.descriptor.version.version).isEqualTo(dseSSTable.descriptor.version.version);
        assertThat(index(cfs).getIndexContext().getView().getSSTableIndex(written.descriptor).getVersion())
        .isEqualTo(release);
        IndexFiles ours = describe(cfs, written);
        Map<String, String> ourDigests = digests(written.descriptor);

        // the components whose bytes are identical to DSE's: the per-sstable ones except the aa partition offsets,
        // which point into the data file, plus the column's completion marker
        SortedSet<String> identical = new TreeSet<>();
        ourDigests.forEach((name, digest) -> {
            if (digest.equals(dseDigests.get(name)))
                identical.add(name);
        });
        assertThat(identical).as("SAI components byte for byte identical to DSE's").isEqualTo(IDENTICAL.get(release));

        assertFixtureRows(fixture);

        // everything else is equal, but for what the postings decide (see assertAaPostings and assertCaPostings)
        Set<String> relaxed = release == Version.AA ? AA_RELAXED : CA_RELAXED;
        assertThat(ours.facts.get("version")).isEqualTo(release.toString());
        assertThat(differences(strict(ours.facts, relaxed), strict(dse.facts, relaxed)))
        .as("index files written at version " + release + " against DSE's")
        .isEmpty();
        assertBoundsFollowPostings(ours);
        assertBoundsFollowPostings(dse);
        if (release == Version.AA)
            assertAaPostings(ours, dse, documentedRows(fixture));
        else
            assertCaPostings(ours, dse, documentedRows(fixture));

        writeFixtureRows(rows);
        flush(KEYSPACE_NAME, TABLE_NAME);
        compact(KEYSPACE_NAME, TABLE_NAME);
        SSTableReader compacted = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertThat(compacted.descriptor).isNotEqualTo(written.descriptor);
        assertThat(index(cfs).getIndexContext().getView().getSSTableIndex(compacted.descriptor).getVersion())
        .isEqualTo(release);
        assertThat(saiFileNames(compacted.descriptor)).isEqualTo(fixtureSaiDigests(fixture).keySet());
        IndexFiles compactedFiles = describe(cfs, compacted);
        assertThat(compactedFiles.keys).isEqualTo(dse.keys);
        assertThat(keysOfPostings(compactedFiles)).as("the keys of the postings of each term, after a compaction")
                                                  .isEqualTo(livePostings(fixture));
        assertOnePostingPerRow(compactedFiles);
        assertThat(differences(strict(compactedFiles.facts, COMPACTION_RELAXED),
                               strict(dse.facts, COMPACTION_RELAXED)))
        .as("index files compacted at version " + release + " against DSE's")
        .isEmpty();
        assertFixtureRows(fixture);
    }

    /**
     * The {@code aa} format resolves a posting to a partition only, which is read and filtered: the postings of our
     * files and of DSE's must lead to the same partitions. The flush of {@code aa} does not write the postings DSE
     * writes on a table with clustering columns: {@code MemtableIndexWriter} maps the keys of the memtable index to
     * row ids with a {@code RowMapping} keyed by partition-only primary keys that keeps the last row id of each key,
     * so each term has one posting per partition, at the row id of the last row of the partition (its static row
     * when it has no other), and {@code numRows} counts those row ids; the values of rows that a deletion removed
     * from a partition that survives keep a posting there. DSE writes one posting per row holding the value, and so
     * does an index build of this tree. Queries are not affected: such a posting leads to the partition, whose rows
     * are read and filtered. The shape is asserted, so that a change is noticed.
     */
    private static void assertAaPostings(IndexFiles ours, IndexFiles dse, Map<List<Object>, String> live)
    {
        // DSE: one posting per row holding the value, counted by numRows; ours: one per partition, at its last row
        assertThat(dse.numRows()).isEqualTo(dse.postingCount())
                                 // the 195 live rows holding a value and the stale posting of (2, ck1)
                                 .isEqualTo(196);
        assertThat(dse.postings.values().stream().flatMap(List::stream).filter(p -> !dse.isLastRowOfPartition(p)))
        .as("DSE's postings to rows other than the last of their partition")
        .isNotEmpty();
        for (Map.Entry<String, List<Posting>> term : ours.postings.entrySet())
        {
            assertThat(term.getValue()).as(term.getKey()).allMatch(ours::isLastRowOfPartition);
            assertThat(term.getValue().stream().map(Posting::partition).distinct().count())
            .as(term.getKey()).isEqualTo(term.getValue().size());
        }
        assertThat(ours.numRows()).isEqualTo(ours.postings.values()
                                                          .stream()
                                                          .flatMap(List::stream)
                                                          .map(p -> p.rowId)
                                                          .distinct()
                                                          .count())
                                 // the 98 partitions holding a value (2, and 4 to 100), and partition 3's static row
                                 .isEqualTo(99);

        // the same partitions for each term, but those where a deletion removed every row holding the value
        Map<String, Set<Integer>> kept = new TreeMap<>();
        Set<String> terms = new TreeSet<>(ours.postings.keySet());
        terms.addAll(dse.postings.keySet());
        for (String term : terms)
        {
            Set<Integer> ourPartitions = ours.partitionsOf(term);
            Set<Integer> dsePartitions = dse.partitionsOf(term);
            assertThat(ourPartitions).as("partitions of " + term).containsAll(dsePartitions);
            Set<Integer> extra = new TreeSet<>(ourPartitions);
            extra.removeAll(dsePartitions);
            for (int partition : extra)
            {
                assertThat(live.entrySet())
                .as("live rows of partition " + partition + " holding " + term)
                .noneMatch(e -> e.getKey().get(0).equals(partition) && term.equals(e.getValue()));
            }
            if (!extra.isEmpty())
                kept.put(term, extra);
        }
        // the values of the rows of partition 3 that the range deletion removed, kept at its static row
        assertThat(kept).isEqualTo(Map.of("val5", Set.of(3), "val6", Set.of(3)));
    }

    /**
     * The postings of our {@code ca} files are a subset of DSE's: DSE keeps a posting for the value of a cell deleted
     * after it was indexed, (2, ck1) with {@code 'val3'}, while this tree removes it from the memtable index when the
     * cell is deleted. Queries are not affected: the row read through that posting holds no such value.
     */
    private static void assertCaPostings(IndexFiles ours, IndexFiles dse, Map<List<Object>, String> live)
    {
        Map<String, List<String>> missing = new TreeMap<>();
        Set<String> terms = new TreeSet<>(ours.postings.keySet());
        terms.addAll(dse.postings.keySet());
        for (String term : terms)
        {
            List<Posting> ourPostings = ours.postings.getOrDefault(term, List.of());
            List<Posting> dsePostings = dse.postings.getOrDefault(term, List.of());
            assertThat(dsePostings).as("postings of " + term).containsAll(ourPostings);
            for (Posting posting : dsePostings)
            {
                if (ourPostings.contains(posting))
                    continue;
                List<Object> row = Arrays.asList(posting.partition(), posting.clustering());
                assertThat(live).as("row of the posting " + posting + " of " + term).containsKey(row);
                assertThat(live.get(row)).as("v of the row of the posting " + posting + " of " + term).isNull();
                missing.computeIfAbsent(term, t -> new ArrayList<>()).add(posting.toString());
            }
        }
        assertThat(missing).isEqualTo(Map.of("val3", List.of("97=2:ck1")));
    }

    /** The row id bounds of each segment are those of its postings, and the max key that of the last one. */
    private static void assertBoundsFollowPostings(IndexFiles files)
    {
        List<Posting> postings = files.postings.values().stream().flatMap(List::stream).collect(Collectors.toList());
        assertThat(postings).isNotEmpty();
        Posting min = postings.stream().min(Comparator.comparingLong(p -> p.rowId)).orElseThrow();
        Posting max = postings.stream().max(Comparator.comparingLong(p -> p.rowId)).orElseThrow();
        assertThat(files.facts.get("segment.0.minSSTableRowId")).isEqualTo(Long.toString(min.rowId));
        assertThat(files.facts.get("segment.0.maxSSTableRowId")).isEqualTo(Long.toString(max.rowId));
        assertThat(files.facts.get("segment.0.maxKey")).isEqualTo(max.key);
    }

    /**
     * One posting for each live row holding a value, each at its own row id, counted by {@code numRows}; the segment
     * starts at the first of them, and its row id bounds, max key, stored partition key bounds and min term are those
     * of the postings.
     */
    private static void assertOnePostingPerRow(IndexFiles files)
    {
        assertThat(files.postings.values().stream().flatMap(List::stream).map(p -> p.rowId).distinct().count())
        .as("row ids of the postings").isEqualTo(files.postingCount());
        assertThat(files.numRows()).as("the row count of the segment").isEqualTo(files.postingCount());
        assertBoundsFollowPostings(files);
        List<Posting> postings = files.postings.values().stream().flatMap(List::stream).collect(Collectors.toList());
        Posting min = postings.stream().min(Comparator.comparingLong(p -> p.rowId)).orElseThrow();
        Posting max = postings.stream().max(Comparator.comparingLong(p -> p.rowId)).orElseThrow();
        assertThat(files.facts.get("segment.0.storedMinKey")).isEqualTo(Integer.toString(min.partition()));
        assertThat(files.facts.get("segment.0.storedMaxKey")).isEqualTo(Integer.toString(max.partition()));
        assertThat(files.facts.get("segment.0.segmentRowIdOffset"))
        .isEqualTo(files.facts.get("segment.0.minSSTableRowId"));
        assertThat(files.facts.get("segment.0.minTerm")).isEqualTo(Collections.min(files.postings.keySet()));
    }

    /** {@code facts} without those whose name ends with one of {@code relaxed}. */
    private static SortedMap<String, String> strict(SortedMap<String, String> facts, Set<String> relaxed)
    {
        SortedMap<String, String> strict = new TreeMap<>(facts);
        strict.keySet().removeIf(name -> relaxed.stream().anyMatch(name::endsWith));
        return strict;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the fixture table

    private ColumnFamilyStore createFixtureSchema()
    {
        schemaChange("CREATE KEYSPACE " + KEYSPACE_NAME +
                     " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TYPE test_ks.addr (street text, zip int)");
        schemaChange("CREATE TABLE test_ks.t (id int, ck text, fu frozen<addr>, l list<int>, m map<text, int>, " +
                     "n bigint, s int static, tp frozen<tuple<int, text>>, u addr, v text, PRIMARY KEY (id, ck)) " +
                     "WITH CLUSTERING ORDER BY (ck ASC)");
        schemaChange("CREATE CUSTOM INDEX " + INDEX_NAME + " ON test_ks.t (v) USING 'StorageAttachedIndex'");
        waitForIndexQueryable(KEYSPACE_NAME, INDEX_NAME);
        ColumnFamilyStore cfs = table();
        cfs.disableAutoCompaction();
        return cfs;
    }

    /**
     * Writes {@code rows}, the rows read from a fixture (in the order of {@link #COLUMNS}, unset where the fixture
     * holds no value), with the statements of {@code test/data/dse-compat/README.md}: partitions 1 and 3 inserted as
     * listed there, the static value of partition 3 and the other rows inserted with the values of the fixture,
     * {@code v = 'val3'} for (2, ck1), then the three deletions.
     */
    private void writeFixtureRows(List<ByteBuffer[]> rows) throws Throwable
    {
        for (int i : new int[]{ 1, 3 })
        {
            for (int j = 1; j <= 2; j++)
            {
                int k = 2 * (i - 1) + j;
                execute(String.format("INSERT INTO test_ks.t (id, ck, fu, l, m, n, s, tp, u, v) VALUES (%d, 'ck%d', " +
                                      "{street: 'Street%d', zip: %d}, [%d, %d, %d], {'m': %d}, %d, %d, " +
                                      "(%d, 'tuple%d'), {street: 'Avenue%d', zip: %d}, 'val%d')",
                                      i, j, i, 100000 + i, i, i + 1, i + 2, i, 100 * k, 10 * i, i, i, i, 200000 + i,
                                      k));
            }
        }
        String insert = "INSERT INTO test_ks.t (" + String.join(", ", COLUMNS) + ") VALUES (" +
                        COLUMNS.stream().map(c -> "?").collect(Collectors.joining(", ")) + ')';
        int ck = COLUMNS.indexOf("ck");
        int v = COLUMNS.indexOf("v");
        int written = 0;
        for (ByteBuffer[] row : rows)
        {
            // the static-only row of partition 3: its rows are inserted above, its static value as the fixture has it
            if (row[ck] == ByteBufferUtil.UNSET_BYTE_BUFFER)
            {
                assertThat(Int32Type.instance.compose(row[0])).isEqualTo(3);
                assertThat(Int32Type.instance.compose(row[COLUMNS.indexOf("s")])).isEqualTo(30);
                execute("INSERT INTO test_ks.t (id, s) VALUES (?, ?)", row[0], row[COLUMNS.indexOf("s")]);
                continue;
            }
            // the row whose v the cell deletion below removes is inserted with the v listed in the README
            if (row[v] == ByteBufferUtil.UNSET_BYTE_BUFFER)
            {
                assertThat(List.of(Int32Type.instance.compose(row[0]), UTF8Type.instance.compose(row[ck])))
                .isEqualTo(List.of(2, "ck1"));
                row = row.clone();
                row[v] = UTF8Type.instance.decompose("val3");
            }
            execute(insert, (Object[]) row);
            written++;
        }
        assertThat(written).isEqualTo(DseFixtures.COLLECTION_TABLE_LIVE_REGULAR_ROWS);
        execute("DELETE FROM test_ks.t WHERE id = 1");
        execute("DELETE v FROM test_ks.t WHERE id = 2 AND ck = 'ck1'");
        execute("DELETE FROM test_ks.t WHERE id = 3 AND ck >= 'ck1' AND ck <= 'ck2'");
    }

    /**
     * The live regular rows of the fixture, {@code [id, ck]} to {@code v}, as {@code test/data/dse-compat/README.md}
     * lists them: partitions 1 and 3 deleted, {@code v} of (2, ck1) deleted, and {@code v = 'val<k>'} for the others,
     * with {@code k = 2 * (id - 1) + j} in the 6.8.65 set and in partition 2 of the 6.9.26 set, and
     * {@code k = 2 * id + j} in the other partitions of the 6.9.26 set ({@code j} is 1 for {@code ck1}, 2 for
     * {@code ck2}).
     */
    private static Map<List<Object>, String> documentedRows(DseVersion fixture)
    {
        Map<List<Object>, String> rows = new LinkedHashMap<>();
        for (int i = 1; i <= 100; i++)
        {
            if (i == 1 || i == 3)
                continue;
            for (int j = 1; j <= 2; j++)
            {
                int k = fixture == DseVersion.DSE_6_8_65 || i == 2 ? 2 * (i - 1) + j : 2 * i + j;
                rows.put(List.of(i, "ck" + j), i == 2 && j == 1 ? null : "val" + k);
            }
        }
        assertThat(rows).hasSize(DseFixtures.COLLECTION_TABLE_LIVE_REGULAR_ROWS);
        return rows;
    }

    /** The rows of {@code rows} whose {@code v} is one of {@code values}, as {@code [id, ck]}. */
    private static List<List<Object>> rowsOf(Map<List<Object>, String> rows, String... values)
    {
        return rowsWhere(rows, Set.of(values)::contains);
    }

    /** The rows of {@code rows} whose {@code v} is set and matches {@code predicate}, as {@code [id, ck]}. */
    private static List<List<Object>> rowsWhere(Map<List<Object>, String> rows, Predicate<String> predicate)
    {
        return rows.entrySet()
                   .stream()
                   .filter(e -> e.getValue() != null && predicate.test(e.getValue()))
                   .map(Map.Entry::getKey)
                   .collect(Collectors.toList());
    }

    /** What the table answers without the index and through it is the data of {@code fixture}. */
    private void assertFixtureRows(DseVersion fixture) throws Throwable
    {
        Map<List<Object>, String> documented = documentedRows(fixture);

        // no index: every row of the table
        Map<List<Object>, String> scanned = new LinkedHashMap<>();
        for (UntypedResultSet.Row row : execute("SELECT id, ck, v FROM test_ks.t"))
        {
            if (row.has("ck"))
                scanned.put(List.of(row.getInt("id"), row.getString("ck")), row.has("v") ? row.getString("v") : null);
        }
        assertThat(scanned).containsExactlyInAnyOrderEntriesOf(documented);
        assertThat(execute("SELECT count(*) FROM test_ks.t").one().getLong("count"))
        .isEqualTo(DseFixtures.COLLECTION_TABLE_COUNT_STAR);

        // through the index: every value written, the deleted ones included, and some never written
        for (int k = 1; k <= MAX_VALUE + 1; k++)
        {
            String value = "val" + k;
            assertThat(rows(EQ, value)).as(value).isEqualTo(rowsOf(documented, value));
        }
        assertThat(rows(IN))
        .containsExactlyInAnyOrderElementsOf(rowsOf(documented, "val4", "val50", "val3", "val6", "val200"));
        assertThat(rows(OR)).isNotEmpty()
                            .containsExactlyInAnyOrderElementsOf(rowsOf(documented, "val9", "val8", "val1"));
        // with a filter on a column the index does not cover (n = 100 * k in both sets)
        List<Object> val50 = Iterables.getOnlyElement(rowsOf(documented, "val50"));
        assertThat(rows("SELECT id, ck FROM test_ks.t WHERE v = 'val50' AND n = 5000 ALLOW FILTERING"))
        .containsExactly(val50);
        assertThat(rows("SELECT id, ck FROM test_ks.t WHERE v = 'val50' AND n = 5100 ALLOW FILTERING")).isEmpty();
        // a range on text: served by the index (refused without ALLOW FILTERING otherwise), with the rows of the README
        assertThat(rows("SELECT id, ck FROM test_ks.t WHERE v > 'val98'"))
        .isNotEmpty()
        .containsExactlyInAnyOrderElementsOf(rowsWhere(documented, v -> v.compareTo("val98") > 0));
        // across many terms and the stale postings: val5, val6 at partition 3 in an aa flush of this tree, val3 at
        // (2, ck1) in DSE's ca files
        assertThat(rows("SELECT id, ck FROM test_ks.t WHERE v >= 'val3' AND v < 'val7'"))
        .isNotEmpty()
        .containsExactlyInAnyOrderElementsOf(rowsWhere(documented,
                                                       v -> v.compareTo("val3") >= 0 && v.compareTo("val7") < 0));
        // an inclusive upper bound
        assertThat(rows("SELECT id, ck FROM test_ks.t WHERE v > 'val98' AND v <= 'val99'"))
        .isNotEmpty()
        .containsExactlyInAnyOrderElementsOf(rowsWhere(documented,
                                                       v -> v.compareTo("val98") > 0 && v.compareTo("val99") <= 0));
        // within one partition
        assertThat(rows("SELECT id, ck FROM test_ks.t WHERE id = ? AND v = 'val50'", val50.get(0)))
        .containsExactly(val50);
        assertThat(rows("SELECT id, ck FROM test_ks.t WHERE id = ? AND v = 'val50'", (int) val50.get(0) + 1))
        .isEmpty();
    }

    private List<List<Object>> rows(String query, Object... values) throws Throwable
    {
        List<List<Object>> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(query, values))
            rows.add(List.of(row.getInt("id"), row.getString("ck")));
        return rows;
    }

    private ColumnFamilyStore createLongTermsSchema()
    {
        schemaChange("CREATE KEYSPACE " + KEYSPACE_NAME +
                     " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE test_ks." + LONG_TERMS_TABLE + " (k int PRIMARY KEY, v text)");
        schemaChange("CREATE CUSTOM INDEX " + LONG_TERMS_INDEX + " ON test_ks." + LONG_TERMS_TABLE +
                     " (v) USING 'StorageAttachedIndex'");
        waitForIndexQueryable(KEYSPACE_NAME, LONG_TERMS_INDEX);
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE_NAME).getColumnFamilyStore(LONG_TERMS_TABLE);
        cfs.disableAutoCompaction();
        return cfs;
    }

    private ColumnFamilyStore createNumericSchema()
    {
        schemaChange("CREATE KEYSPACE " + KEYSPACE_NAME +
                     " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE test_ks." + NUMERIC_TABLE + " (k int PRIMARY KEY, v int)");
        schemaChange("CREATE CUSTOM INDEX " + NUMERIC_INDEX + " ON test_ks." + NUMERIC_TABLE +
                     " (v) USING 'StorageAttachedIndex'");
        waitForIndexQueryable(KEYSPACE_NAME, NUMERIC_INDEX);
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE_NAME).getColumnFamilyStore(NUMERIC_TABLE);
        cfs.disableAutoCompaction();
        return cfs;
    }

    /** The first 200 hex digits of the SHA-256 of {@code "<k>-0"}, then of {@code "<k>-1"}, and so on. */
    private static String longTerm(int k) throws NoSuchAlgorithmException
    {
        MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
        StringBuilder term = new StringBuilder();
        for (int i = 0; term.length() < 200; i++)
            term.append(Hex.bytesToHex(sha256.digest((k + "-" + i).getBytes(StandardCharsets.UTF_8))));
        return term.substring(0, 200);
    }

    /** Verifies the sstable as {@code nodetool verify} does without {@code --quick}. */
    private static void verify(ColumnFamilyStore cfs, SSTableReader sstable)
    {
        try (IVerifier verifier = sstable.getVerifier(cfs, new OutputHandler.LogOutput(), false,
                                                      IVerifier.options().build()))
        {
            verifier.verify();
        }
    }

    // ---------------------------------------------------------------------------------------------------------------
    // a node start over DSE's files

    /**
     * Creates the fixture table and its index, then, with the table empty, does what a node start does to a table
     * whose directory holds the sstable of {@code fixture}: the directory is cleaned as the startup checks do
     * ({@code ColumnFamilyStore.scrubDataDirectories}), the sstables found in it are opened and added to the table
     * before any index exists (its storage handler's {@code loadInitialSSTables}), then the index is
     * registered as a new table registers it ({@code addIndex(..., true)} in the constructor of
     * {@code ColumnFamilyStore}), and its initialization task runs while the node is {@code STARTING}, so it validates
     * the files it finds, the checksums of the per-sstable ones ({@link #rebuildsCorruptDseIndexAtStart}), and the
     * pre-join task of the index runs.
     */
    private ColumnFamilyStore startWithFixture(DseVersion fixture) throws Exception
    {
        return startWithFixture(fixture, directory -> {});
    }

    /** What is done to the copied files of the fixture before the start. */
    private interface FileChange
    {
        void apply(Path directory) throws IOException;
    }

    private ColumnFamilyStore startWithFixture(DseVersion fixture, FileChange change)
    throws Exception
    {
        return startWithFiles(createFixtureSchema(), INDEX_NAME, DseFixtures.sstableComponents(fixture), change);
    }

    /** As {@link #startWithFixture}, for the empty table {@code cfs}, its index {@code indexName} and {@code files}. */
    private ColumnFamilyStore startWithFiles(ColumnFamilyStore cfs,
                                             String indexName,
                                             List<Path> files,
                                             FileChange change)
    throws Exception
    {
        assertThat(cfs.getLiveSSTables()).isEmpty();
        IndexMetadata indexMetadata = cfs.metadata().indexes.get(indexName).orElseThrow();
        // the index the schema holds is registered again below, as at start; until then the table has none
        cfs.indexManager.removeIndex(indexName);

        Path directory = cfs.getDirectories().getDirectoryForNewSSTables().toPath();
        for (Path file : files)
            Files.copy(file, directory.resolve(file.getFileName()));
        change.apply(directory);

        // the startup checks clean each table directory before the tables open
        ColumnFamilyStore.scrubDataDirectories(cfs.metadata());
        Collection<SSTableReader> sstables = cfs.getStorageHandler().loadInitialSSTables();
        assertThat(sstables).hasSize(1);

        boolean wasStarting = StorageService.instance.isStarting();
        assertThat(wasStarting || StorageService.instance.isNormal()).as(StorageService.instance.getOperationMode())
                                                                     .isTrue();
        // only the builds of this start
        SAIUtil.INDEX_BUILD_COUNTER.reset();
        StorageService.instance.setStartingModeUnsafe();
        try
        {
            cfs.indexManager.addIndex(indexMetadata, true).get();
            // then, before the node joins, the pre-join task of the index
            cfs.indexManager.executePreJoinTasksBlocking(false);
        }
        finally
        {
            if (wasStarting)
                StorageService.instance.setStartingModeUnsafe();
            else
                StorageService.instance.setNormalModeUnsafe();
        }
        waitForIndexQueryable(KEYSPACE_NAME, indexName);
        return cfs;
    }

    // ---------------------------------------------------------------------------------------------------------------
    // the index files, decoded with the readers of this tree

    /**
     * What the index files of {@code sstable} hold that does not depend on when they were written, nor on the bytes
     * of the data file they index: the version; the component file names, without the sstable's own prefix, and
     * those its TOC lists; the byte order, the header (magic and version) and the footer (magic and algorithm id) of
     * each component, but not its checksum, which is validated instead; the group metadata decoded (value counts,
     * block sizes and offsets) but not the partition offsets themselves, which point into the data file; every row
     * id of the per-sstable primary key map with its key; the column metadata of each segment decoded (row counts,
     * row id bounds, key and term bounds, the components with their attribute names, and apart the root, offset and
     * length of each, which follow from the postings); and, apart from the facts, every term of the index with the
     * row ids and keys of its posting list.
     */
    private static IndexFiles describe(ColumnFamilyStore cfs, SSTableReader sstable) throws IOException
    {
        IndexFiles files = new IndexFiles();
        IndexContext context = index(cfs).getIndexContext();
        IndexDescriptor descriptor = IndexDescriptor.load(sstable, Set.of(context));
        IndexComponents.ForRead perSSTable = descriptor.perSSTableComponents();
        IndexComponents.ForRead perIndex = descriptor.perIndexComponents(context);
        assertThat(perSSTable.isComplete()).isTrue();
        assertThat(perIndex.isComplete()).isTrue();
        assertThat(perSSTable.isValid(true)).as("per-sstable components of " + sstable.descriptor).isTrue();
        assertThat(perIndex.isValid(true)).as("per-index components of " + sstable.descriptor).isTrue();
        assertThat(perIndex.version()).isEqualTo(perSSTable.version());

        SortedMap<String, String> facts = files.facts;
        facts.put("version", perSSTable.version().toString());
        facts.put("files", saiFileNames(sstable.descriptor).toString());
        facts.put("toc", tocSaiEntries(sstable.descriptor).toString());
        for (IndexComponents.ForRead components : List.of(perSSTable, perIndex))
        {
            facts.put(prefix(components) + "components", components.all()
                                                                   .stream()
                                                                   .map(c -> c.componentType().name())
                                                                   .sorted()
                                                                   .collect(Collectors.toList())
                                                                   .toString());
            for (IndexComponent.ForRead component : components.all())
                describeEnvelope(component, facts);
        }

        MetadataSource groupMeta = MetadataSource.loadMetadata(perSSTable);
        for (IndexComponent.ForRead component : perSSTable.all())
        {
            String name = "groupMeta." + component.componentType().name() + '.';
            switch (component.componentType())
            {
                case TOKEN_VALUES:
                case OFFSETS_VALUES:
                case PRIMARY_KEY_BLOCK_OFFSETS:
                    NumericValuesMeta values = new NumericValuesMeta(groupMeta.get(component));
                    facts.put(name + "valueCount", Long.toString(values.valueCount));
                    facts.put(name + "blockSize", Integer.toString(values.blockSize));
                    facts.put(name + "blockMetaOffset", Long.toString(values.blockMetaOffset));
                    break;
                case PRIMARY_KEY_BLOCKS:
                    SortedTermsMeta terms = new SortedTermsMeta(groupMeta.get(component));
                    facts.put(name + "count", Long.toString(terms.count));
                    facts.put(name + "maxTermLength", Integer.toString(terms.maxTermLength));
                    facts.put(name + "trieFP", Long.toString(terms.trieFP));
                    break;
                default:
                    // the completion marker, the metadata itself and the key trie have no entry of their own
            }
        }

        try (SSTableContext sstableContext = SSTableContext.create(sstable, perSSTable);
             PrimaryKeyMap primaryKeys = sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap())
        {
            long count = primaryKeys.count();
            facts.put("primaryKeys.count", Long.toString(count));
            List<String> keys = new ArrayList<>();
            for (long rowId = 0; rowId < count; rowId++)
            {
                files.keys.add(key(primaryKeys.primaryKeyFromRowId(rowId)));
                keys.add(rowId + "=" + files.keys.get((int) rowId));
            }
            facts.put("primaryKeys", keys.toString());

            MetadataSource indexMeta = MetadataSource.loadMetadata(perIndex);
            List<SegmentMetadata> segments = SegmentMetadata.load(indexMeta, context, sstableContext);
            // the partition key bounds as stored, which the reader skips
            List<SegmentMetadata> stored = SegmentMetadata.loadWithoutFullResolutionBounds(indexMeta, context);
            facts.put("segments", Integer.toString(segments.size()));
            for (int i = 0; i < segments.size(); i++)
            {
                SegmentMetadata segment = segments.get(i);
                String name = "segment." + i + '.';
                facts.put(name + "version", segment.version.toString());
                facts.put(name + "segmentRowIdOffset", Long.toString(segment.segmentRowIdOffset));
                facts.put(name + "numRows", Long.toString(segment.numRows));
                facts.put(name + "minSSTableRowId", Long.toString(segment.minSSTableRowId));
                facts.put(name + "maxSSTableRowId", Long.toString(segment.maxSSTableRowId));
                facts.put(name + "totalTermCount", Long.toString(segment.totalTermCount));
                facts.put(name + "termsDistribution", String.valueOf(segment.termsDistribution));
                facts.put(name + "minKey", key(segment.minKey));
                facts.put(name + "maxKey", key(segment.maxKey));
                facts.put(name + "storedMinKey", key(stored.get(i).minKey));
                facts.put(name + "storedMaxKey", key(stored.get(i).maxKey));
                facts.put(name + "minTerm", UTF8Type.instance.compose(segment.minTerm));
                facts.put(name + "maxTerm", UTF8Type.instance.compose(segment.maxTerm));
                Map<String, Map<String, String>> components = new TreeMap<>(segment.componentMetadatas.asMap());
                facts.put(name + "components", components.entrySet()
                                                         .stream()
                                                         .map(e -> e.getKey() + new TreeSet<>(e.getValue().keySet()))
                                                         .collect(Collectors.toList())
                                                         .toString());
                facts.put(name + "componentLayout", components.toString());
                files.postings.putAll(postings(context, perIndex, segment, primaryKeys));
            }
            assertThat(segments).hasSize(1);
        }
        return files;
    }

    /** What {@link #describe} finds in the index files of an sstable. */
    private static final class IndexFiles
    {
        /** The facts compared one by one, by name. */
        private final SortedMap<String, String> facts = new TreeMap<>();
        /** The key of each row id of the per-sstable map. */
        private final List<String> keys = new ArrayList<>();
        /** Each term with its postings. */
        private final Map<String, List<Posting>> postings = new LinkedHashMap<>();

        private long numRows()
        {
            return Long.parseLong(facts.get("segment.0.numRows"));
        }

        private long postingCount()
        {
            return postings.values().stream().mapToLong(List::size).sum();
        }

        private Set<Integer> partitionsOf(String term)
        {
            return postings.getOrDefault(term, List.of())
                           .stream()
                           .map(Posting::partition)
                           .collect(Collectors.toCollection(TreeSet::new));
        }

        /** Whether the row id of {@code posting} is the last of its partition in the per-sstable map. */
        private boolean isLastRowOfPartition(Posting posting)
        {
            int next = (int) posting.rowId + 1;
            return next == keys.size() || partitionOf(keys.get(next)) != posting.partition();
        }
    }

    /** The partition of a key as {@link #key} writes it. */
    private static int partitionOf(String key)
    {
        return Integer.parseInt(key.split(":")[0]);
    }

    /** A posting: an sstable row id and the key the per-sstable map gives it, {@code <id>[:<ck>]}. */
    private static final class Posting
    {
        private final long rowId;
        private final String key;

        private Posting(long rowId, String key)
        {
            this.rowId = rowId;
            this.key = key;
        }

        private int partition()
        {
            return partitionOf(key);
        }

        private String clustering()
        {
            String[] parts = key.split(":");
            return parts.length > 1 ? parts[1] : null;
        }

        @Override
        public boolean equals(Object o)
        {
            return o instanceof Posting && ((Posting) o).rowId == rowId && ((Posting) o).key.equals(key);
        }

        @Override
        public int hashCode()
        {
            return Long.hashCode(rowId) * 31 + key.hashCode();
        }

        @Override
        public String toString()
        {
            return rowId + "=" + key;
        }
    }

    /** The facts that differ between {@code ours} and {@code dse}, or that only one of them has, one line each. */
    private static List<String> differences(SortedMap<String, String> ours, SortedMap<String, String> dse)
    {
        SortedSet<String> names = new TreeSet<>(ours.keySet());
        names.addAll(dse.keySet());
        return names.stream()
                    .filter(name -> ours.containsKey(name) != dse.containsKey(name)
                                    || !Objects.equals(ours.get(name), dse.get(name)))
                    .map(name -> name + ": ours " + ours.get(name) + ", DSE's " + dse.get(name))
                    .collect(Collectors.toList());
    }

    /** {@code perSSTable.} or {@code perIndex.}, to name the facts of one group of components. */
    private static String prefix(IndexComponents components)
    {
        return components.isPerIndexGroup() ? "perIndex." : "perSSTable.";
    }

    /** The byte order, header and footer of a component file, and its length if it is a completion marker. */
    private static void describeEnvelope(IndexComponent.ForRead component, Map<String, String> facts)
    throws IOException
    {
        String name = prefix(component.parent()) + component.componentType().name() + '.';
        byte[] bytes = Files.readAllBytes(component.file().toPath());
        facts.put(name + "byteOrder", component.byteOrder().toString());
        if (component.isCompletionMarker())
        {
            facts.put(name + "length", Integer.toString(bytes.length));
            return;
        }
        assertThat(bytes.length).as(component.file().toString()).isGreaterThanOrEqualTo(HEADER_LENGTH + FOOTER_LENGTH);
        facts.put(name + "header", Hex.bytesToHex(Arrays.copyOfRange(bytes, 0, HEADER_LENGTH)));
        facts.put(name + "footer", Hex.bytesToHex(Arrays.copyOfRange(bytes,
                                                                      bytes.length - FOOTER_LENGTH,
                                                                      bytes.length - FOOTER_CHECKSUM_LENGTH)));
        try (IndexInput input = component.openInput())
        {
            facts.put(name + "headerVersion", SAICodecUtils.checkHeader(input).toString());
            SAICodecUtils.validateChecksum(input, component.parent().version());
        }
    }

    /** Each term of the segment, in the order of the index, with its postings. */
    private static Map<String, List<Posting>> postings(IndexContext context,
                                                       IndexComponents.ForRead perIndex,
                                                       SegmentMetadata segment,
                                                       PrimaryKeyMap primaryKeys) throws IOException
    {
        SegmentMetadata.ComponentMetadata termsData = segment.componentMetadatas.get(IndexComponentType.TERMS_DATA);
        String footerPointer = termsData.attributes.get(SAICodecUtils.FOOTER_POINTER);
        ByteComparable.Version encoding = perIndex.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        Map<String, List<Posting>> terms = new LinkedHashMap<>();
        FileHandle termsFile = perIndex.get(IndexComponentType.TERMS_DATA).createFileHandle();
        FileHandle postingsFile = null;
        TermsReader termsReader;
        try
        {
            postingsFile = perIndex.get(IndexComponentType.POSTING_LISTS).createFileHandle();
            termsReader = new TermsReader(context, termsFile, encoding, postingsFile, termsData.root,
                                          footerPointer == null ? -1 : Long.parseLong(footerPointer),
                                          perIndex.version());
        }
        catch (Throwable t)
        {
            // the reader owns the handles once built, and closes them
            FileUtils.closeQuietly(termsFile, postingsFile);
            throw t;
        }
        try (TermsReader reader = termsReader;
             TermsIterator iterator = reader.allTerms())
        {
            while (iterator.hasNext())
            {
                byte[] term = ByteSourceInverse.readBytes(iterator.next().asComparableBytes(encoding));
                List<Posting> postings = new ArrayList<>();
                try (PostingList list = iterator.postings())
                {
                    int posting;
                    while ((posting = list.nextPosting()) != PostingList.END_OF_STREAM)
                    {
                        long rowId = segment.segmentRowIdOffset + posting;
                        postings.add(new Posting(rowId, key(primaryKeys.primaryKeyFromRowId(rowId))));
                    }
                }
                terms.put(new String(term, StandardCharsets.UTF_8), postings);
            }
        }
        return terms;
    }

    /** A primary key as {@code <id>:<ck>}, {@code <id>} alone for a key without clustering. */
    private static String key(PrimaryKey key)
    {
        PrimaryKey loaded = key.loadDeferred();
        String id = Integer.toString(Int32Type.instance.compose(loaded.partitionKey().getKey()));
        if (loaded.clustering() == null || loaded.clustering().size() == 0)
            return id;
        return id + ':' + UTF8Type.instance.compose(loaded.clustering().bufferAt(0));
    }

    /** The names of the SAI files of {@code descriptor}, without the sstable's own prefix. */
    private static SortedSet<String> saiFileNames(Descriptor descriptor) throws IOException
    {
        return saiFileNames(descriptor.directory.toPath(), descriptor.filenamePart() + Descriptor.FILENAME_SEPARATOR);
    }

    /** The names of the SAI files under {@code directory} whose name starts with {@code prefix}, without it. */
    private static SortedSet<String> saiFileNames(Path directory, String prefix) throws IOException
    {
        try (Stream<Path> files = Files.list(directory))
        {
            return files.map(p -> p.getFileName().toString())
                        .filter(name -> name.startsWith(prefix))
                        .map(name -> name.substring(prefix.length()))
                        .filter(name -> name.startsWith("SAI"))
                        .collect(Collectors.toCollection(TreeSet::new));
        }
    }

    /** The SAI components the TOC of {@code descriptor} lists. */
    private static SortedSet<String> tocSaiEntries(Descriptor descriptor) throws IOException
    {
        return Files.readAllLines(descriptor.fileFor(Component.parse("TOC.txt", descriptor.version.format)).toPath())
                    .stream()
                    .filter(entry -> entry.startsWith("SAI"))
                    .collect(Collectors.toCollection(TreeSet::new));
    }

    /** A digest of every file directly under {@code directory} (subdirectories left out), by file name. */
    private static Map<String, String> digests(Path directory) throws IOException
    {
        Map<String, String> digests = new TreeMap<>();
        try (Stream<Path> files = Files.list(directory))
        {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList()))
            {
                byte[] digest = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file));
                digests.put(file.getFileName().toString(), Hex.bytesToHex(digest));
            }
        }
        catch (NoSuchAlgorithmException e)
        {
            throw new AssertionError(e);
        }
        return digests;
    }

    /** A digest of each SAI file of the fixture of {@code fixture}, by its name without the sstable's own prefix. */
    private static Map<String, String> fixtureSaiDigests(DseVersion fixture) throws IOException
    {
        Map<String, String> digests = new TreeMap<>();
        digests(DseFixtures.sstableDirectory(fixture)).forEach((name, digest) -> {
            if (name.startsWith(FIXTURE_PREFIX + "SAI"))
                digests.put(name.substring(FIXTURE_PREFIX.length()), digest);
        });
        return digests;
    }

    /** A digest of each SAI file of {@code descriptor}, by its name without the sstable's own prefix. */
    private static Map<String, String> digests(Descriptor descriptor) throws IOException
    {
        String prefix = descriptor.filenamePart() + Descriptor.FILENAME_SEPARATOR;
        Map<String, String> digests = new TreeMap<>();
        digests(descriptor.directory.toPath()).forEach((name, digest) -> {
            if (name.startsWith(prefix + "SAI"))
                digests.put(name.substring(prefix.length()), digest);
        });
        return digests;
    }

    // ---------------------------------------------------------------------------------------------------------------

    /**
     * The SAI version a node upgraded from the DSE release of {@code fixture} writes: the one the default selector
     * takes from its storage mode, {@code DSE_6_8} or {@code DSE_6_9}.
     */
    private static Version releaseVersionOf(DseVersion fixture)
    {
        int minor = DseCompat.dse6MinorAndPatch(new CassandraVersion(fixture.releaseVersion))[0];
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(minor == 8 ? StorageCompatibilityMode.DSE_6_8
                                                                  : StorageCompatibilityMode.DSE_6_9);
        try
        {
            return Version.Selector.DEFAULT.select(KEYSPACE_NAME);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    private static ColumnFamilyStore table()
    {
        return Keyspace.open(KEYSPACE_NAME).getColumnFamilyStore(TABLE_NAME);
    }

    private static StorageAttachedIndex index(ColumnFamilyStore cfs)
    {
        return index(cfs, INDEX_NAME);
    }

    private static StorageAttachedIndex index(ColumnFamilyStore cfs, String name)
    {
        return (StorageAttachedIndex) cfs.indexManager.getIndexByName(name);
    }
}
