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
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.index.sai.*;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.disk.MemtableTermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.TrackingIndexFileUtils;
import org.apache.cassandra.index.sai.disk.v1.kdtree.KDTreeIndexBuilder;
import org.apache.cassandra.index.sai.disk.v1.trie.InvertedIndexWriter;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.assertj.core.api.Assertions;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class InvertedIndexSearcherTest extends SaiRandomizedTest
{
    public static final int LIMIT = Integer.MAX_VALUE;

    // Use a shared index context to prevent creating too many metrics unnecessarily
    private final IndexContext indexContext = SAITester.createIndexContext("meh", UTF8Type.instance);

    private final Version version;

    @ParametersFactory()
    public static Collection<Object[]> data()
    {
        // Required because it configures SEGMENT_BUILD_MEMORY_LIMIT, which is needed for Version.AA
        if (DatabaseDescriptor.getRawConfig() == null)
            DatabaseDescriptor.setConfig(DatabaseDescriptor.loadConfig());
        return Version.ALL.stream().map(v -> new Object[]{v}).collect(Collectors.toList());
    }

    @Before
    public void setCurrentSAIVersion()
    {
        SAIUtil.setCurrentVersion(version);
    }

    public InvertedIndexSearcherTest(Version version)
    {
        this.version = version;
    }

    @BeforeClass
    public static void setupCQLTester()
    {
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @Test
    public void testPrimaryKeyMapFactoryCount()
    {
        assertEquals(Long.MAX_VALUE, KDTreeIndexBuilder.TEST_PRIMARY_KEY_MAP_FACTORY.count());
    }

    @Test
    public void testEqQueriesAgainstStringIndex() throws Exception
    {
        doTestEqQueriesAgainstStringIndex(version);
    }

    private void doTestEqQueriesAgainstStringIndex(Version version) throws Exception
    {
        final int numTerms = randomIntBetween(64, 512), numPostings = randomIntBetween(256, 1024);
        final List<InvertedIndexBuilder.TermsEnum> termsEnum = buildTermsEnum(version, numTerms, numPostings);

        try (IndexSearcher searcher = buildIndexAndOpenSearcher(numTerms, termsEnum))
        {
            for (int t = 0; t < numTerms; ++t)
            {
                try (KeyRangeIterator results = searcher.search(new Expression(indexContext)
                        .add(Operator.EQ, termsEnum.get(t).originalTermBytes), null, new QueryContext(), false))
                {
                    assertTrue(results.hasNext());

                    for (int p = 0; p < numPostings; ++p)
                    {
                        final int expectedToken = termsEnum.get(t).postings.get(p);
                        assertTrue(results.hasNext());
                        final long actualToken = results.next().token().getLongValue();
                        assertEquals(expectedToken, actualToken);
                    }
                    assertFalse(results.hasNext());
                }

                try (KeyRangeIterator results = searcher.search(new Expression(indexContext)
                        .add(Operator.EQ, termsEnum.get(t).originalTermBytes), null, new QueryContext(), false))
                {
                    assertTrue(results.hasNext());

                    // test skipping to the last block
                    final int idxToSkip = numPostings - 7;
                    // tokens are equal to their corresponding row IDs
                    final long tokenToSkip = termsEnum.get(t).postings.get(idxToSkip);
                    results.skipTo(SAITester.TEST_FACTORY.createTokenOnly(new Murmur3Partitioner.LongToken(tokenToSkip)));

                    for (int p = idxToSkip; p < numPostings; ++p)
                    {
                        final long expectedToken = termsEnum.get(t).postings.get(p);
                        final long actualToken = results.next().token().getLongValue();
                        assertEquals(expectedToken, actualToken);
                    }
                }
            }

            // try searching for terms that weren't indexed
            final String tooLongTerm = randomSimpleString(10, 12);
            KeyRangeIterator results = searcher.search(new Expression(indexContext)
                                                    .add(Operator.EQ, UTF8Type.instance.decompose(tooLongTerm)), null, new QueryContext(), false);
            assertFalse(results.hasNext());

            final String tooShortTerm = randomSimpleString(1, 2);
            results = searcher.search(new Expression(indexContext)
                                      .add(Operator.EQ, UTF8Type.instance.decompose(tooShortTerm)), null, new QueryContext(), false);
            assertFalse(results.hasNext());
        }
    }

    /**
     * A range search of more terms than the open posting lists returns every row of the key range: bounded on both
     * sides, ending at the minimum token, wrapping around the ring, and ending at or after the last key of the
     * segment.
     */
    @Test
    public void testRangeSearchReadsRowsOfKeyRange() throws Exception
    {
        int maxLazyPostingLists = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(2);
        int numTerms = 16, numPostings = 40;
        // the rows from 0 to 639, one in each term in turn, whose tokens in the test primary key map are their row ids
        List<InvertedIndexBuilder.TermsEnum> termsEnum = buildTermsEnum(version, numTerms, numPostings);
        for (int t = 0; t < numTerms; t++)
            for (int p = 0; p < numPostings; p++)
                termsEnum.get(t).postings.set(p, t + numTerms * p);
        try (IndexSearcher searcher = buildIndexAndOpenSearcher(numTerms, termsEnum, 639))
        {
            Expression range = new Expression(indexContext).add(Operator.GTE, termsEnum.get(0).originalTermBytes);
            PartitionPosition minimum = token(Long.MIN_VALUE).minKeyBound();
            PartitionPosition after100 = token(100).maxKeyBound();
            PartitionPosition after400 = token(400).maxKeyBound();
            assertReadsRows(searcher, range, termsEnum, new Bounds<>(token(100).minKeyBound(), after400), 100, 400);
            assertReadsRows(searcher, range, termsEnum, new Range<>(after100, after400), 101, 400);
            assertReadsRows(searcher, range, termsEnum, new Range<>(after400, minimum), 401, 639);
            assertReadsRows(searcher, range, termsEnum, new Range<>(after400, after100), 401, 100);
            assertReadsRows(searcher, range, termsEnum, new Range<>(after400, token(639).maxKeyBound()), 401, 639);
            assertReadsRows(searcher, range, termsEnum, new Range<>(after400, token(Long.MAX_VALUE).maxKeyBound()), 401, 639);
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(maxLazyPostingLists);
        }
    }

    /** Checks that the search returns the rows from {@code first} to {@code last}, wrapping if {@code first > last}. */
    private void assertReadsRows(IndexSearcher searcher,
                                 Expression expression,
                                 List<InvertedIndexBuilder.TermsEnum> termsEnum,
                                 AbstractBounds<PartitionPosition> keyRange,
                                 long first,
                                 long last) throws IOException
    {
        Set<Long> expected = new TreeSet<>();
        for (InvertedIndexBuilder.TermsEnum term : termsEnum)
            for (var posting : term.postings)
            {
                boolean inRange = first <= last
                                  ? posting.value >= first && posting.value <= last
                                  : posting.value >= first || posting.value <= last;
                if (inRange)
                    expected.add((long) posting.value);
            }
        Set<Long> actual = new TreeSet<>();
        try (KeyRangeIterator results = searcher.search(expression, keyRange, new QueryContext(), false))
        {
            while (results.hasNext())
                actual.add(results.next().token().getLongValue());
        }
        Assertions.assertThat(actual).as(keyRange.toString()).containsAll(expected);
    }

    private static Token token(long value)
    {
        return new Murmur3Partitioner.LongToken(value);
    }

    @Test
    public void testUnsupportedOperator() throws Exception
    {
        final int numTerms = randomIntBetween(5, 15), numPostings = randomIntBetween(5, 20);
        final List<InvertedIndexBuilder.TermsEnum> termsEnum = buildTermsEnum(version, numTerms, numPostings);

        try (IndexSearcher searcher = buildIndexAndOpenSearcher(numTerms, termsEnum))
        {
            searcher.search(new Expression(indexContext)
                            .add(Operator.NEQ, UTF8Type.instance.decompose("a")), null, new QueryContext(), false);

            fail("Expect IllegalArgumentException thrown, but didn't");
        }
        catch (IllegalArgumentException e)
        {
            // expected
        }
    }

    /** A pattern search that rejects every term of its prefix range leaves no input of the index open. */
    @Test
    public void testPatternWithoutAcceptedTermClosesInputs() throws Exception
    {
        Iterator<String> values = List.of("apple", "apricot").iterator();
        List<InvertedIndexBuilder.TermsEnum> termsEnum = InvertedIndexBuilder.buildStringTermsEnum(version, 2, 1, values::next, () -> nextInt(0, 4));

        try (IndexSearcher searcher = buildIndexAndOpenSearcher(2, termsEnum))
        {
            TrackingIndexFileUtils tracking = (TrackingIndexFileUtils) IndexFileUtils.instance();
            int openInputs = tracking.getOpenInputs().size();
            try (KeyRangeIterator results = searcher.search(new Expression(indexContext)
                                                            .add(Operator.LIKE_MATCHES, UTF8Type.instance.decompose("a_%z")), null, new QueryContext(), false))
            {
                assertFalse(results.hasNext());
            }
            assertEquals(openInputs, tracking.getOpenInputs().size());
        }
    }

    private IndexSearcher buildIndexAndOpenSearcher(int terms, List<InvertedIndexBuilder.TermsEnum> termsEnum) throws IOException
    {
        return buildIndexAndOpenSearcher(terms, termsEnum, Long.MAX_VALUE);
    }

    /** The tokens of the rows in the primary key map are their row ids, so that of the last key is {@code maxRow}. */
    private IndexSearcher buildIndexAndOpenSearcher(int terms, List<InvertedIndexBuilder.TermsEnum> termsEnum, long maxRow) throws IOException
    {
        final IndexDescriptor indexDescriptor = newIndexDescriptor();
        final String index = newIndex();
        final IndexContext indexContext = SAITester.createIndexContext(index, UTF8Type.instance);

        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(indexContext);
        SegmentMetadataBuilder metadataBuilder = new SegmentMetadataBuilder(0, components);
        metadataBuilder.setRowIdRange(0, maxRow);
        metadataBuilder.setKeyRange(SAITester.TEST_FACTORY.createTokenOnly(DatabaseDescriptor.getPartitioner().getMinimumToken()),
                                    SAITester.TEST_FACTORY.createTokenOnly(token(maxRow)));
        metadataBuilder.setTermRange(termsEnum.get(0).originalTermBytes,
                                     termsEnum.get(terms - 1).originalTermBytes);

        try (InvertedIndexWriter writer = new InvertedIndexWriter(components))
        {
            var iter = termsEnum.stream().map(InvertedIndexBuilder::toTermWithFrequency).iterator();
            Int2IntHashMap docLengths = createMockDocLengths(termsEnum);
            MemtableTermsIterator termsIterator = new MemtableTermsIterator(null, null, iter);
            SegmentMetadata.ComponentMetadataMap indexMetas = writer.writeAll(metadataBuilder.intercept(termsIterator), docLengths);
            metadataBuilder.setComponentsMetadata(indexMetas);
            metadataBuilder.setNumRows(docLengths.values().stream().mapToInt(i -> i).sum());
        }

        final SegmentMetadata segmentMetadata = metadataBuilder.build();

        try (PerIndexFiles indexFiles = new PerIndexFiles(components))
        {
            SSTableContext sstableContext = mock(SSTableContext.class);
            when(sstableContext.primaryKeyMapFactory()).thenReturn(KDTreeIndexBuilder.TEST_PRIMARY_KEY_MAP_FACTORY);
            when(sstableContext.usedPerSSTableComponents()).thenReturn(indexDescriptor.perSSTableComponents());
            final IndexSearcher searcher = version.onDiskFormat().newIndexSearcher(sstableContext,
                                                                                   indexContext,
                                                                                   indexFiles,
                                                                                   segmentMetadata);
            Assertions.assertThat(searcher).isInstanceOf(InvertedIndexSearcher.class);
            return searcher;
        }
    }

    private List<InvertedIndexBuilder.TermsEnum> buildTermsEnum(Version version, int terms, int postings)
    {
        return InvertedIndexBuilder.buildStringTermsEnum(version, terms, postings, () -> randomSimpleString(3, 5), () -> nextInt(0, terms * postings * 2));
    }

    private Int2IntHashMap createMockDocLengths(List<InvertedIndexBuilder.TermsEnum> termsEnum)
    {
        Int2IntHashMap docLengths = new Int2IntHashMap(Integer.MIN_VALUE);
        for (InvertedIndexBuilder.TermsEnum term : termsEnum)
        {
            for (var cursor : term.postings)
                docLengths.put(cursor.value, 1);
        }
        return docLengths;
    }

    private ByteBuffer wrap(ByteComparable bc)
    {
        return ByteBuffer.wrap(ByteSourceInverse.readBytes(bc.asComparableBytes(TypeUtil.BYTE_COMPARABLE_VERSION)));
    }
}
