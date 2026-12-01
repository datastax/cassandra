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

import java.io.Closeable;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexInput;
import org.apache.cassandra.index.sai.disk.v1.postings.LazyMergePostingList;
import org.apache.cassandra.index.sai.disk.v1.postings.PostingsReader;
import org.apache.cassandra.index.sai.disk.v1.postings.ScanningPostingsReader;
import org.apache.cassandra.index.sai.disk.v1.trie.ReverseTrieTermsDictionaryReader;
import org.apache.cassandra.index.sai.disk.v1.trie.TrieTermsDictionaryReader;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.util.automaton.CompiledAutomaton;

import static org.apache.cassandra.index.sai.utils.SAICodecUtils.validate;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Synchronous reader of terms dictionary and postings lists to produce a {@link PostingList} with matching row ids.
 *
 * {@link #exactMatch(ByteComparable, QueryEventListener.TrieIndexEventListener, QueryContext)} does:
 * <ul>
 * <li>{@link TermQuery#lookupTermDictionary(ByteComparable)}: does term dictionary lookup to find the posting list file
 * position</li>
 * <li>{@link TermQuery#getPostingReader(long)}: reads posting list block summary and initializes posting read which
 * reads the first block of the posting list into memory</li>
 * </ul>
 */
public class TermsReader implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private final IndexContext indexContext;
    private final FileHandle termDictionaryFile;
    private final FileHandle postingsFile;
    private final long termDictionaryRoot;
    private final Version version;
    private final ByteComparable.Version termDictionaryFileEncodingVersion;

    /**
     * The largest number of posting lists that a range query keeps open in a segment, see
     * {@link LazyMergePostingList}. An open {@link PostingsReader} retains a few hundred bytes.
     */
    private static volatile int maxLazyPostingLists = Math.max(1, CassandraRelevantProperties.SAI_RANGE_QUERY_MAX_LAZY_POSTING_LISTS.getInt());

    @VisibleForTesting
    public static int getMaxLazyPostingLists()
    {
        return maxLazyPostingLists;
    }

    @VisibleForTesting
    public static void setMaxLazyPostingLists(int max)
    {
        maxLazyPostingLists = max;
    }

    public TermsReader(IndexContext indexContext,
                       FileHandle termsData,
                       ByteComparable.Version termsDataEncodingVersion,
                       FileHandle postingLists,
                       long root,
                       long termsFooterPointer,
                       Version version) throws IOException
    {
        this.indexContext = indexContext;
        this.version = version;
        termDictionaryFile = termsData;
        postingsFile = postingLists;
        termDictionaryRoot = root;
        this.termDictionaryFileEncodingVersion = termsDataEncodingVersion;

        try (final IndexInput indexInput = IndexFileUtils.instance().openInput(termDictionaryFile))
        {
            // if the pointer is -1 then this is a previous version of the index
            // use the old way to validate the footer
            // the footer pointer is used due to encrypted indexes padding extra bytes
            if (termsFooterPointer == -1)
            {
                validate(indexInput);
            }
            else
            {
                validate(indexInput, termsFooterPointer);
            }
        }

        try (final IndexInput indexInput = IndexFileUtils.instance().openInput(postingsFile))
        {
            validate(indexInput);
        }
    }

    @Override
    public void close()
    {
        try
        {
            termDictionaryFile.close();
        }
        finally
        {
            postingsFile.close();
        }
    }

    public TermsIterator allTerms()
    {
        return allTerms(true);
    }

    public TermsIterator allTerms(boolean ascending)
    {
        // blocking, since we use it only for segment merging for now
        return ascending ? new TermsScanner(version, this.indexContext.getValidator())
                         : new ReverseTermsScanner();
    }

    /**
     * Iterates, in the given order, the terms of an ordering scan restricted by the given prefix or automaton pattern
     * expression ({@code LIKE} on the ordering column): the terms starting with the prefix, or the terms accepted by
     * the automaton, which all start with its common prefix. Only the range of terms starting with that prefix is
     * read. Only valid for non-composite literal indexes, whose terms are stored as their raw bytes.
     */
    public TermsIterator patternTerms(Expression filter, boolean ascending)
    {
        byte[] prefix;
        CompiledAutomaton automaton;
        if (filter.getOp() == Expression.Op.PREFIX)
        {
            prefix = ByteBufferUtil.getArray(filter.lower.value.encoded);
            automaton = null;
        }
        else
        {
            assert filter.getOp() == Expression.Op.AUTOMATON : "Not a pattern expression: " + filter;
            prefix = filter.getAutomatonCommonPrefix();
            automaton = filter.getAutomaton();
        }
        ByteComparable lower = bound(prefix);
        ByteComparable upper = prefixUpperBound(prefix);
        Predicate<byte[]> termFilter = patternFilter(prefix, automaton);
        return ascending ? new TermsScanner(lower, upper, true, termFilter)
                         : new ReverseTermsScanner(lower, upper, true, termFilter);
    }

    /**
     * Iterates, in the given order, the terms of an ordering scan restricted by the given
     * {@link Expression#isLiteralTermRange() literal term range} on the ordering column. Only the terms of the
     * range are read.
     * <p>
     * The lower bound must not be above the upper one: the scans don't detect it, and the descending one would
     * return terms out of the range, which only the filtering of the rows by the query discards.
     */
    public TermsIterator rangeTerms(Expression range, boolean ascending)
    {
        Preconditions.checkArgument(range.isLiteralTermRange(), "Not a literal term range: %s", range);
        ByteComparable lower = range.getLiteralRangeScanStart(version);
        ByteComparable upper = range.getEncodedUpperBoundByteComparable(version);
        boolean upperInclusive = range.upper == null || range.upper.inclusive;
        return ascending ? new TermsScanner(lower, upper, upperInclusive, null)
                         : new ReverseTermsScanner(lower, upper, upperInclusive, null);
    }

    public PostingList exactMatch(ByteComparable term, QueryEventListener.TrieIndexEventListener perQueryEventListener, QueryContext context)
    {
        perQueryEventListener.onSegmentHit();
        return new TermQuery(term, perQueryEventListener, context).execute();
    }

    /**
     * Range query that uses the lower and upper bounds to retrieve the search results within the range. When
     * the expression is not null, it post-filters results using the expression.
     */
    public PostingList rangeMatch(Expression exp, ByteComparable lower, ByteComparable upper, QueryEventListener.TrieIndexEventListener perQueryEventListener, QueryContext context)
    {
        return rangeMatch(exp, lower, upper, perQueryEventListener, context, context::rowLimit);
    }

    /**
     * Same as {@link #rangeMatch(Expression, ByteComparable, ByteComparable, QueryEventListener.TrieIndexEventListener, QueryContext)},
     * with an explicit {@code expectedRows} hint used to size the initial capacity of the lazy merge posting list.
     *
     * @param expectedRows the estimated number of rows this segment is expected to produce (e.g. segment-adjusted query limit),
     *                     evaluated only if the range has terms
     */
    public PostingList rangeMatch(Expression exp, ByteComparable lower, ByteComparable upper, QueryEventListener.TrieIndexEventListener perQueryEventListener, QueryContext context, IntSupplier expectedRows)
    {
        perQueryEventListener.onSegmentHit();
        Predicate<byte[]> termFilter = exp == null ? null : term -> exp.isSatisfiedBy(ByteBuffer.wrap(term));
        return new RangeQuery(termFilter, lower, upper, true, perQueryEventListener, context, expectedRows).execute();
    }

    /**
     * Range query over the terms from {@code lower}, included, to {@code upper}, included or not as requested. Used
     * by the prefix scans over {@code [enc(prefix), nextOf(enc(prefix)))} and by the ranges of the non-composite
     * literal indexes, whose terms are stored order-preserving and without terminator at every index version: an
     * exclusive upper bound cannot be encoded in the bound itself, so the scan of the trie stops before the term
     * equal to it.
     *
     * @param lower the inclusive lower bound of the scan, {@code null} if unbounded
     * @param upper the upper bound of the scan, {@code null} if unbounded
     * @param upperInclusive whether the term equal to {@code upper} is part of the range
     */
    public PostingList rangeMatch(ByteComparable lower, ByteComparable upper, boolean upperInclusive, QueryEventListener.TrieIndexEventListener perQueryEventListener, QueryContext context)
    {
        return rangeMatch(lower, upper, upperInclusive, perQueryEventListener, context, context::rowLimit);
    }

    /**
     * Same as {@link #rangeMatch(ByteComparable, ByteComparable, boolean, QueryEventListener.TrieIndexEventListener, QueryContext)},
     * with an explicit {@code expectedRows} hint used to size the initial capacity of the lazy merge posting list.
     *
     * @param expectedRows the estimated number of rows this segment is expected to produce (e.g. segment-adjusted query limit),
     *                     evaluated only if the range has terms
     */
    public PostingList rangeMatch(ByteComparable lower, ByteComparable upper, boolean upperInclusive, QueryEventListener.TrieIndexEventListener perQueryEventListener, QueryContext context, IntSupplier expectedRows)
    {
        perQueryEventListener.onSegmentHit();
        return new RangeQuery(null, lower, upper, upperInclusive, perQueryEventListener, context, expectedRows).execute();
    }

    /**
     * Intersects the terms dictionary with a byte-level automaton (the non-prefix LIKE matching engine, see
     * {@link AutomatonQueries}) and returns the union of the posting lists of all accepted terms.
     * <p>
     * This is only correct for indexes over non-composite literal types: those store the raw, unterminated term
     * bytes in the trie at every index version (see {@code OnDiskFormat#encodeForTrie}), so the automaton can be run
     * directly over the stored bytes. Callers are responsible for that guard.
     * <p>
     * The terms accepted by the automaton all start with its common prefix, so the intersection is a range query
     * over {@code [commonPrefix, nextOf(commonPrefix))} keeping the terms the automaton accepts. The scan visits
     * every term of that range: past a {@code %} wildcard, every term starting with the literal prefix of the
     * pattern may match. Only patterns with a {@code _} wildcard could skip terms by seeking.
     *
     * @param automaton the compiled byte-level automaton to intersect with the dictionary
     * @param perQueryEventListener the event listener
     * @param context the query context
     * @return the union of the posting lists of all matching terms, possibly {@link PostingList#EMPTY}
     */
    @VisibleForTesting
    public PostingList intersect(CompiledAutomaton automaton,
                                 QueryEventListener.TrieIndexEventListener perQueryEventListener,
                                 QueryContext context)
    {
        return intersect(automaton, AutomatonQueries.commonPrefixBytes(automaton), perQueryEventListener, context, context::rowLimit);
    }

    /**
     * Same as {@link #intersect(CompiledAutomaton, QueryEventListener.TrieIndexEventListener, QueryContext)}, with
     * the automaton's common byte prefix ({@link AutomatonQueries#commonPrefixBytes}) computed by the caller, so
     * that it isn't recomputed for every segment a query intersects (see {@code Expression#getAutomatonCommonPrefix()}).
     */
    public PostingList intersect(CompiledAutomaton automaton,
                                 byte[] commonPrefix,
                                 QueryEventListener.TrieIndexEventListener perQueryEventListener,
                                 QueryContext context)
    {
        return intersect(automaton, commonPrefix, perQueryEventListener, context, context::rowLimit);
    }

    /**
     * Same as {@link #intersect(CompiledAutomaton, byte[], QueryEventListener.TrieIndexEventListener, QueryContext)},
     * with an explicit {@code expectedRows} hint used to size the initial capacity of the lazy merge posting list.
     *
     * @param expectedRows the estimated number of rows this segment is expected to produce (e.g. segment-adjusted query limit),
     *                     evaluated only if the range has terms
     */
    public PostingList intersect(CompiledAutomaton automaton,
                                 byte[] commonPrefix,
                                 QueryEventListener.TrieIndexEventListener perQueryEventListener,
                                 QueryContext context,
                                 IntSupplier expectedRows)
    {
        perQueryEventListener.onSegmentHit();
        ByteComparable lower = commonPrefix.length == 0
                               ? null
                               : ByteComparable.preencoded(termDictionaryFileEncodingVersion, commonPrefix);
        // the end bound of the scan is inclusive, but the automaton rejects nextOf(commonPrefix)
        byte[] upperBytes = AutomatonQueries.prefixUpperBound(commonPrefix);
        ByteComparable upper = upperBytes == null
                               ? null
                               : ByteComparable.preencoded(termDictionaryFileEncodingVersion, upperBytes);
        return new RangeQuery(term -> LikePatterns.accepts(automaton, term), lower, upper, true, perQueryEventListener, context, expectedRows).execute();
    }

    @VisibleForTesting
    public class TermQuery
    {
        private final IndexInput postingsInput;
        private final IndexInput postingsSummaryInput;
        private final QueryEventListener.TrieIndexEventListener listener;
        private final long lookupStartTime;
        private final QueryContext context;

        private ByteComparable term;

        TermQuery(ByteComparable term, QueryEventListener.TrieIndexEventListener listener, QueryContext context)
        {
            this.listener = listener;
            // If the second open throws, the constructor exits before the caller could clean up: close the first
            // input on the way out instead of leaking it.
            postingsInput = IndexFileUtils.instance().openInput(postingsFile);
            try
            {
                postingsSummaryInput = IndexFileUtils.instance().openInput(postingsFile);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(postingsInput);
                throw t;
            }
            this.term = term;
            lookupStartTime = nanoTime();
            this.context = context;
        }

        public PostingList execute()
        {
            try
            {
                long postingOffset = lookupTermDictionary(term);
                if (postingOffset == PostingList.OFFSET_NOT_FOUND)
                {
                    FileUtils.closeQuietly(postingsInput);
                    FileUtils.closeQuietly(postingsSummaryInput);
                    return null;
                }

                context.checkpoint();

                // when posting is found, resources will be closed when posting reader is closed.
                return getPostingReader(postingOffset);
            }
            catch (Throwable e)
            {
                //TODO Is there an equivalent of AOE in OS?
                if (!(e instanceof AbortedOperationException))
                    logger.error(indexContext.logMessage("Failed to execute term query"), e);

                closeOnException();
                throw Throwables.cleaned(e);
            }
        }

        private void closeOnException()
        {
            FileUtils.closeQuietly(postingsInput);
            FileUtils.closeQuietly(postingsSummaryInput);
        }

        public long lookupTermDictionary(ByteComparable term)
        {
            try (TrieTermsDictionaryReader reader = new TrieTermsDictionaryReader(termDictionaryFile.instantiateRebufferer(null, ReadPattern.SEQUENTIAL), termDictionaryRoot, termDictionaryFileEncodingVersion))
            {
                final long offset = reader.exactMatch(term);

                listener.onTraversalComplete(nanoTime() - lookupStartTime, TimeUnit.NANOSECONDS);

                if (offset == TrieTermsDictionaryReader.NOT_FOUND)
                    return PostingList.OFFSET_NOT_FOUND;

                return offset;
            }
        }

        public PostingsReader getPostingReader(long offset) throws IOException
        {
            PostingsReader.BlocksSummary header = new PostingsReader.BlocksSummary(postingsSummaryInput, offset);

            return new PostingsReader(postingsInput, header, readFrequencies(), listener.postingListEventListener());
        }
    }

    public class RangeQuery
    {
        private final QueryEventListener.TrieIndexEventListener listener;
        private final long lookupStartTime;
        private final QueryContext context;
        private final IntSupplier expectedRows;

        @Nullable
        private final Predicate<byte[]> termFilter;
        private final ByteComparable lower;
        private final ByteComparable upper;
        private final boolean upperInclusive;

        // When the term filter is not null, only the terms it accepts are read
        RangeQuery(@Nullable Predicate<byte[]> termFilter, ByteComparable lower, ByteComparable upper, boolean upperInclusive, QueryEventListener.TrieIndexEventListener listener, QueryContext context, IntSupplier expectedRows)
        {
            this.listener = listener;
            this.termFilter = termFilter;
            lookupStartTime = Clock.Global.nanoTime();
            this.context = context;
            this.lower = lower;
            this.upper = upper;
            this.upperInclusive = upperInclusive;
            this.expectedRows = expectedRows;
        }

        public PostingList execute()
        {
            // Note: we always pass true for include start because we use the ByteComparable terminator above
            // to selectively determine when we have a match on the first/last term. This is probably part of the API
            // that could change, but it's been there for a bit, so we'll leave it for now.
            try (TrieTermsDictionaryReader reader = termsOfTheRange())
            {
                if (!reader.hasNext())
                    return PostingList.EMPTY;

                context.checkpoint();
                PostingList postings = readAndMergePostings();

                listener.onTraversalComplete(Clock.Global.nanoTime() - lookupStartTime, TimeUnit.NANOSECONDS);

                return postings;
            }
            catch (Throwable e)
            {
                if (!(e instanceof AbortedOperationException))
                    logger.error(indexContext.logMessage("Failed to execute term query"), e);

                throw Throwables.cleaned(e);
            }
        }

        private TrieTermsDictionaryReader termsOfTheRange()
        {
            return new TrieTermsDictionaryReader(termDictionaryFile.instantiateRebufferer(null, ReadPattern.SEQUENTIAL),
                                                 termDictionaryRoot,
                                                 lower,
                                                 upper,
                                                 true,
                                                 upperInclusive,
                                                 termFilter != null,
                                                 termDictionaryFileEncodingVersion);
        }

        /**
         * Merges the posting lists of the terms of the range accepted by the term filter, if any, into a single
         * posting list. It assumes that the posting list for each term is sorted.
         * <p>
         * Only as many posting lists as the query needs are open at a time, see {@link LazyMergePostingList}.
         *
         * @return the posting lists for the terms matching the query.
         */
        private PostingList readAndMergePostings() throws IOException
        {
            // index inputs will be closed by the returned posting list;
            // if the second open throws, the first must be closed here instead of leaking
            IndexInput postingsInput = IndexFileUtils.instance().openInput(postingsFile);
            IndexInput postingsSummaryInput = null;
            try
            {
                postingsSummaryInput = IndexFileUtils.instance().openInput(postingsFile);
                int minLazyPostingLists = Math.min(16, maxLazyPostingLists);
                // Twice the expected rows, because some of the rows may be dropped after the index
                int initCapacity = (int) Math.min(Math.max(2L * expectedRows.getAsInt(), minLazyPostingLists), maxLazyPostingLists);
                PostingList postings = new LazyMergePostingList(new RangePostingLists(postingsInput, postingsSummaryInput),
                                                                initCapacity,
                                                                maxLazyPostingLists);
                if (!postings.isEmpty())
                    return postings;

                // the searchers drop an empty posting list without closing it
                postings.close();
                return PostingList.EMPTY;
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(postingsInput);
                FileUtils.closeQuietly(postingsSummaryInput);
                throw t;
            }
        }

        /**
         * The posting lists of the terms of the range, identified by their offsets in the postings file. Closes the
         * inputs that the posting lists share.
         */
        private class RangePostingLists implements LazyMergePostingList.Source
        {
            private final IndexInput postingsInput;
            private final IndexInput postingsSummaryInput;
            private int opened = 0;

            RangePostingLists(IndexInput postingsInput, IndexInput postingsSummaryInput)
            {
                this.postingsInput = postingsInput;
                this.postingsSummaryInput = postingsSummaryInput;
            }

            @Override
            public CloseableIterator<Long> postingListIds()
            {
                return new PostingsOffsets(termsOfTheRange());
            }

            @Override
            public PostingList open(long postingsOffset) throws IOException
            {
                opened++;
                // All the users of the summary input seek before they read, so the readers can share it.
                var blocksSummary = new PostingsReader.BlocksSummary(postingsSummaryInput,
                                                                     postingsOffset,
                                                                     PostingsReader.InputCloser.NOOP);
                return new PostingsReader(postingsInput,
                                          blocksSummary,
                                          readFrequencies(),
                                          listener.postingListEventListener(),
                                          PostingsReader.InputCloser.NOOP);
            }

            @Override
            public void close() throws IOException
            {
                listener.onPostingListsMerged(opened);
                FileUtils.close(postingsInput, postingsSummaryInput);
            }
        }

        /**
         * The offsets of the posting lists of the terms that the term filter, if any, accepts. Checks the query
         * context for cancellation/timeout every {@link #CHECKPOINT_PERIOD} terms read, accepted or not.
         */
        private class PostingsOffsets implements CloseableIterator<Long>
        {
            /** The number of terms read between two checkpoints. */
            private static final int CHECKPOINT_PERIOD = 1024;

            private final TrieTermsDictionaryReader reader;
            private long next = -1;
            private int read = 0;

            PostingsOffsets(TrieTermsDictionaryReader reader)
            {
                this.reader = reader;
            }

            @Override
            public boolean hasNext()
            {
                while (next < 0 && reader.hasNext())
                    next = nextPostingsOffset();
                return next >= 0;
            }

            @Override
            public Long next()
            {
                if (!hasNext())
                    throw new NoSuchElementException();
                long offset = next;
                next = -1;
                return offset;
            }

            @Override
            public void close()
            {
                reader.close();
            }

            /**
             * @return the offset of the posting list of the next term, or -1 if the term filter rejects the term
             */
            private long nextPostingsOffset()
            {
                if ((++read % CHECKPOINT_PERIOD) == 0)
                    context.checkpoint();

                if (termFilter == null)
                    return reader.nextAsLong();

                Pair<ByteComparable, Long> entry = reader.next();
                return termFilter.test(ByteSourceInverse.readBytes(entry.left.asComparableBytes(termDictionaryFileEncodingVersion)))
                       ? entry.right
                       : -1;
            }
        }
    }

    private boolean readFrequencies()
    {
        return indexContext.isAnalyzed() && version.onOrAfter(Version.BM25_EARLIEST);
    }

    /**
     * Iterates the terms of the terms dictionary read by the given reader, in its order, with their postings, keeping
     * only those accepted by the filter, if any.
     */
    private abstract class AbstractTermsScanner<T extends Iterator<Pair<ByteComparable, Long>> & AutoCloseable> implements TermsIterator
    {
        protected final T terms;
        @Nullable
        private final Predicate<byte[]> filter;
        private final IndexInput postingsInput;
        private final IndexInput postingsSummaryInput;
        private Pair<ByteComparable, Long> entry;
        private Pair<ByteComparable, Long> pending;

        AbstractTermsScanner(T terms, @Nullable Predicate<byte[]> filter)
        {
            this.terms = terms;
            this.filter = filter;
            // If an open throws, the constructor exits before the caller could clean up: close what was already
            // opened on the way out instead of leaking it.
            IndexInput postings = null;
            try
            {
                postings = IndexFileUtils.instance().openInput(postingsFile);
                this.postingsSummaryInput = IndexFileUtils.instance().openInput(postingsFile);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(postings);
                FileUtils.closeQuietly(terms);
                throw t;
            }
            this.postingsInput = postings;
        }

        @Override
        @SuppressWarnings("resource")
        public PostingList postings() throws IOException
        {
            assert entry != null;
            var blockSummary = new PostingsReader.BlocksSummary(postingsSummaryInput, entry.right, PostingsReader.InputCloser.NOOP);
            return new ScanningPostingsReader(postingsInput, blockSummary, readFrequencies());
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(terms);
            FileUtils.closeQuietly(postingsInput);
            FileUtils.closeQuietly(postingsSummaryInput);
        }

        @Override
        public ByteBuffer getMinTerm()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer getMaxTerm()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteComparable next()
        {
            if (!hasNext())
                return null;
            entry = pending;
            pending = null;
            return entry.left;
        }

        @Override
        public boolean hasNext()
        {
            if (pending != null)
                return true;

            while (terms.hasNext())
            {
                Pair<ByteComparable, Long> candidate = terms.next();
                if (filter == null || filter.test(ByteSourceInverse.readBytes(candidate.left.asComparableBytes(termDictionaryFileEncodingVersion))))
                {
                    pending = candidate;
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * Iterates the terms in ascending order: all of them, or only those of an ordering scan restricted by a pattern
     * (see {@link #patternTerms}) or by a literal range (see {@link #rangeTerms}).
     */
    private class TermsScanner extends AbstractTermsScanner<TrieTermsDictionaryReader>
    {
        private final ByteBuffer minTerm, maxTerm;

        private TermsScanner(Version version, AbstractType<?> type)
        {
            super(new TrieTermsDictionaryReader(termDictionaryFile.instantiateRebufferer(null, ReadPattern.SEQUENTIAL), termDictionaryRoot, termDictionaryFileEncodingVersion), null);
            // We decode based on the logic used to encode the min and max terms in the trie.
            if (version.onOrAfter(Version.DB) && TypeUtil.isComposite(type))
            {
                this.minTerm = indexContext.getValidator().fromComparableBytes(ByteSource.peekable(terms.getMinTerm().asComparableBytes(termDictionaryFileEncodingVersion)), termDictionaryFileEncodingVersion);
                this.maxTerm = indexContext.getValidator().fromComparableBytes(ByteSource.peekable(terms.getMaxTerm().asComparableBytes(termDictionaryFileEncodingVersion)), termDictionaryFileEncodingVersion);
            }
            else
            {
                this.minTerm = ByteBuffer.wrap(ByteSourceInverse.readBytes(terms.getMinTerm().asComparableBytes(termDictionaryFileEncodingVersion)));
                this.maxTerm = ByteBuffer.wrap(ByteSourceInverse.readBytes(terms.getMaxTerm().asComparableBytes(termDictionaryFileEncodingVersion)));
            }
        }

        /**
         * The terms from {@code lower}, included, to {@code upper}, included or not as requested, that the filter
         * accepts. The {@code null} bounds are unbounded.
         */
        private TermsScanner(@Nullable ByteComparable lower, @Nullable ByteComparable upper, boolean upperInclusive, @Nullable Predicate<byte[]> filter)
        {
            super(new TrieTermsDictionaryReader(termDictionaryFile.instantiateRebufferer(null, ReadPattern.SEQUENTIAL),
                                                termDictionaryRoot,
                                                lower,
                                                upper,
                                                true,
                                                upperInclusive,
                                                true,
                                                termDictionaryFileEncodingVersion),
                  filter);
            // reading them would move the reader, and only the full scans of segment merging need them
            this.minTerm = null;
            this.maxTerm = null;
        }

        @Override
        public ByteBuffer getMinTerm()
        {
            if (minTerm == null)
                throw new UnsupportedOperationException();
            return minTerm;
        }

        @Override
        public ByteBuffer getMaxTerm()
        {
            if (maxTerm == null)
                throw new UnsupportedOperationException();
            return maxTerm;
        }
    }

    /**
     * Iterates the terms in descending order: all of them, or only those of an ordering scan restricted by a pattern
     * (see {@link #patternTerms}) or by a literal range (see {@link #rangeTerms}).
     */
    private class ReverseTermsScanner extends AbstractTermsScanner<ReverseTrieTermsDictionaryReader>
    {
        private ReverseTermsScanner()
        {
            super(new ReverseTrieTermsDictionaryReader(termDictionaryFile.instantiateRebufferer(null, ReadPattern.SEQUENTIAL), termDictionaryRoot), null);
        }

        /**
         * The terms from {@code upper}, included or not as requested, down to {@code lower}, included, that the
         * filter accepts. The {@code null} bounds are unbounded.
         */
        private ReverseTermsScanner(@Nullable ByteComparable lower, @Nullable ByteComparable upper, boolean upperInclusive, @Nullable Predicate<byte[]> filter)
        {
            super(new ReverseTrieTermsDictionaryReader(termDictionaryFile.instantiateRebufferer(null, ReadPattern.SEQUENTIAL),
                                                       termDictionaryRoot,
                                                       lower,
                                                       upper,
                                                       upperInclusive,
                                                       termDictionaryFileEncodingVersion),
                  filter);
        }
    }

    /**
     * The upper bound of the terms starting with the prefix, {@code nextOf(prefix)}: the readers include it, so
     * {@link #patternFilter} skips it.
     */
    @Nullable
    private ByteComparable prefixUpperBound(byte[] prefix)
    {
        return bound(AutomatonQueries.prefixUpperBound(prefix));
    }

    @Nullable
    private ByteComparable bound(@Nullable byte[] bytes)
    {
        return bytes == null || bytes.length == 0 ? null : ByteComparable.preencoded(termDictionaryFileEncodingVersion, bytes);
    }

    /**
     * Accepts the terms starting with the prefix, which the automaton, if any, accepts.
     */
    private static Predicate<byte[]> patternFilter(byte[] prefix, @Nullable CompiledAutomaton automaton)
    {
        return term -> startsWith(term, prefix) && (automaton == null || LikePatterns.accepts(automaton, term));
    }

    private static boolean startsWith(byte[] term, byte[] prefix)
    {
        return term.length >= prefix.length && Arrays.equals(term, 0, prefix.length, prefix, 0, prefix.length);
    }
}
