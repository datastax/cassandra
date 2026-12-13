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

package org.apache.cassandra.index.sai.disk.vector;

import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.IntUnaryOperator;
import java.util.function.ToIntFunction;

import com.google.common.annotations.VisibleForTesting;
import org.cliffc.high_scale_lib.NonBlockingHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.StreamingASHIndex;
import io.github.jbellis.jvector.graph.StreamingAffineInt8Index;
import io.github.jbellis.jvector.graph.StreamingIndex;
import io.github.jbellis.jvector.graph.StreamingPQIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.OnDiskParallelGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.OrdinalMapper;
import io.github.jbellis.jvector.graph.disk.RandomAccessOnDiskGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedASH;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.graph.disk.feature.InlineVectors;
import io.github.jbellis.jvector.graph.disk.feature.NVQ;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.quantization.AsymmetricHashing;
import io.github.jbellis.jvector.quantization.CompressedVectors;
import io.github.jbellis.jvector.quantization.MutableASHVectors;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.NVQuantization;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.quantization.VectorCompressor;
import io.github.jbellis.jvector.util.Accountable;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.util.DenseIntMap;
import io.github.jbellis.jvector.util.RamUsageEstimator;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.FloatArray;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.agrona.collections.IntHashSet;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.compaction.CompactionSSTable;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.v2.V2VectorPostingsWriter;
import org.apache.cassandra.index.sai.disk.v5.V5OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter.Structure;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression.CompressionType;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.lucene.util.StringHelper;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil.NUM_SUB_VECTORS;

public class CassandraOnHeapGraph<T> implements Accountable
{
    // Cassandra's PQ features, independent of JVector's
    public enum PQVersion {
        V0, // initial version
        V1, // includes unit vector calculation
    }

    /** minimum number of rows to perform PQ codebook generation */
    public static final int MIN_PQ_ROWS = 1024;

    private static final Logger logger = LoggerFactory.getLogger(CassandraOnHeapGraph.class);
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();

    @VisibleForTesting
    public static boolean PARALLEL_FLUSH_WRITING = CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_ENABLED.getBoolean();

    // The graph writer SAI created last and the parallel writer settings it was given (used only by the parallel
    // writer), set by recordGraphWriter, so tests can check what a flush, an index build or a compaction used.
    public static volatile Class<?> lastGraphWriterClass;
    public static volatile int lastParallelWriterThreads;
    public static volatile boolean lastParallelWriterDirectBuffers;

    // We use the metable reference for easier tracing.
    private final String source;
    private final ColumnQueryMetrics.VectorIndexMetrics columnQueryMetrics;
    private final RamAwareVectorValues vectorValues;
    // the memtable's vectors read in place, when a compressed memtable index's memtable keeps values in place; null otherwise
    private final MemtableVectorValues memtableVectors;
    // the compressed live index (Affine INT8, PQ, or experimental ASH) a memtable index builds and searches its graph
    // with; null for full-precision memtable indexes and indexes built for writing
    private final StreamingIndex<VectorFloat<?>> liveIndex;
    // the model liveIndex started from (StreamingAffineInt8Index.Model, AsymmetricHashing or StreamingPQIndex.Model);
    // null when it started cold, and for full-precision indexes
    private final Object liveModel;
    // null when the graph is built by liveIndex; see builder()
    private final GraphIndexBuilder builder;
    private final IndexContext context;
    private final Memtable memtable;
    private final ColumnMetadata column;
    private final VectorType.VectorSerializer serializer;
    private final VectorSimilarityFunction similarityFunction;
    private final ConcurrentMap<VectorFloat<?>, VectorPostings<T>> postingsMap;
    private final DenseIntMap<VectorPostings<T>> postingsByOrdinal;
    private final NonBlockingHashMap<T, VectorFloat<?>> vectorsByKey;
    private final AtomicInteger nextOrdinal = new AtomicInteger();
    private final VectorSourceModel sourceModel;
    private final InvalidVectorBehavior invalidVectorBehavior;
    private final IntHashSet deletedOrdinals;
    private volatile boolean hasDeletions;
    private volatile boolean allVectorsAreUnitLength;

    // we don't need to explicitly close these since only on-heap resources are involved
    private final ThreadLocal<GraphSearcherAccessManager> searchers;

    private final boolean forSearching;

    /**
     * A graph expected to be written with the version new sstables get now, as a memtable's is.
     *
     * @param forSearching if true, vectorsByKey will be initialized and populated with vectors as they are added
     */
    public CassandraOnHeapGraph(IndexContext context, boolean forSearching, Memtable memtable)
    {
        this(context, forSearching, memtable, Version.current(context.getKeyspace()));
    }

    /**
     * @param version the version the graph is expected to be written with; a flush writes the version of the
     *                components it is given
     */
    public CassandraOnHeapGraph(IndexContext context, boolean forSearching, Memtable memtable, Version version)
    {
        this.source = memtable == null
                      ? "null"
                      : memtable.getClass().getSimpleName() + '@' + Integer.toHexString(memtable.hashCode());
        this.columnQueryMetrics = (ColumnQueryMetrics.VectorIndexMetrics) context.getColumnQueryMetrics();
        var indexConfig = context.getIndexWriterConfig();
        var termComparator = context.getValidator();
        serializer = (VectorType.VectorSerializer) termComparator.getSerializer();
        var dimension = ((VectorType<?>) termComparator).dimension;
        similarityFunction = indexConfig.getSimilarityFunction();
        this.context = context;
        this.memtable = memtable;
        this.column = context.getDefinition();
        // A memtable index builds its graph with compressed codes (Affine INT8 by default) and reranks with
        // full-precision vectors, read from the memtable's stored cells where the memtable keeps them in place.
        // Indexes built for writing (compaction, index builds), versions without V5 postings and the fp setting keep
        // the full-precision graph.
        // An index with ASH quantization on a version that writes ASH codes builds with ASH, so its flushes and index
        // builds write the codes the index kept; under the fp setting its memtable index keeps full precision instead
        // and encodes ASH at flush, as PQ indexes do.
        boolean ashCodes = writesAshCodes(context, version);
        boolean memtableLive = forSearching && memtable != null && usesCompressedLiveIndex(version);
        boolean ashLive = ashCodes && (memtableLive || !forSearching || memtable == null);
        String liveKind = ashLive ? "ash" : CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.getString();
        boolean compressedLive = ashLive || memtableLive;
        memtableVectors = memtableLive ? new MemtableVectorValues(dimension) : null;
        if (memtableVectors != null)
            readsStoredCells = true;
        vectorValues = memtableVectors != null ? memtableVectors : new ConcurrentVectorValues(dimension);
        sourceModel = indexConfig.getSourceModel();
        // We need to be able to inexpensively distinguish different vectors, with a slower path
        // that identifies vectors that are equal but not the same reference.  A comparison-
        // based Map (which only needs to look at vector elements until a difference is found)
        // is thus a better option than hash-based (which has to look at all elements to compute the hash).
        //
        // An index that reads the memtable's vectors keys its maps with one MemtableVector per distinct vector, ordered
        // by hash first so that most comparisons read no floats.
        postingsMap = memtableVectors != null
                      ? new ConcurrentSkipListMap<>((a, b) -> MemtableVector.compare((MemtableVector) a, (MemtableVector) b))
                      : new ConcurrentSkipListMap<>((a, b) -> Arrays.compare(((FloatArray) a).array(), ((FloatArray) b).array()));
        postingsByOrdinal = new DenseIntMap<>(1024);
        deletedOrdinals = new IntHashSet();
        this.forSearching = forSearching;
        vectorsByKey = forSearching ? new NonBlockingHashMap<>() : null;
        invalidVectorBehavior = forSearching ? InvalidVectorBehavior.FAIL : InvalidVectorBehavior.IGNORE;

        int jvectorVersion = version.onDiskFormat().jvectorFileFormatVersion();
        // Assume true until we observe otherwise.
        allVectorsAreUnitLength = true;

        // This is only a warning since it's not a fatal error to write without hierarchy
        if (indexConfig.isHierarchyEnabled() && jvectorVersion < 4)
            logger.warn("Hierarchical graphs configured but node configured with V3OnDiskFormat.JVECTOR_VERSION {}. " +
                        "Skipping setting for {}", jvectorVersion, indexConfig.getIndexName());

        int maxDegree = indexConfig.getAnnMaxDegree(ashCodes);
        int beamWidth = indexConfig.getConstructionBeamWidth();
        float overflow = indexConfig.getNeighborhoodOverflow(1.0f); // no overflow means add will be a bit slower but flush will be faster
        float alpha = indexConfig.getAlpha(dimension > 3 ? 1.2f : 2.0f);
        boolean hierarchy = indexConfig.isHierarchyEnabled() && jvectorVersion >= 4;
        JVectorVersionUtil.applyGraphBuilderSettings();
        if (compressedLive)
        {
            builder = null;
            Function<BuildScoreProvider, GraphIndexBuilder> builders =
                scores -> new GraphIndexBuilder(scores, dimension, maxDegree, beamWidth, overflow, alpha, hierarchy);
            int trainingVectors = CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_TRAINING_VECTORS.getInt();
            boolean finishModelAtFlush = CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX_FINISH_MODEL_AT_FLUSH.getBoolean();
            VectorCompression preferredCompression = indexConfig.getPreferredCompression(dimension);
            if ("pq".equalsIgnoreCase(liveKind) && preferredCompression.type == CompressionType.PRODUCT_QUANTIZATION)
            {
                // PQ codes of the column's configured size, centered as flushes center them. The model is the newest
                // on-disk PQ (as flushes reuse it), else the previous memtable index's, else trained after the cold start.
                var options = new StreamingPQIndex.Options();
                options.trainingCount = Math.max(trainingVectors, 0);
                options.finishModelAtFlush = finishModelAtFlush;
                options.globallyCenter = false;
                StreamingPQIndex.Model model = null;
                var onDisk = getPqIfPresent(context, preferredCompression::equals);
                Object previous = context.getLiveIndexModel();
                if (onDisk != null && onDisk.pq.getOriginalDimension() == dimension)
                    model = new StreamingPQIndex.Model(onDisk.pq, similarityFunction);
                else if (previous instanceof StreamingPQIndex.Model
                         && ((StreamingPQIndex.Model) previous).similarityFunction() == similarityFunction)
                    model = (StreamingPQIndex.Model) previous;
                liveModel = model;
                // a cold start trains 256 clusters per subspace, as flushes do (see computeOrRefineFrom)
                liveIndex = model != null
                            ? StreamingPQIndex.withModel(vectorValues, model, builders, options)
                            : StreamingPQIndex.coldStart(vectorValues, similarityFunction, preferredCompression.getCompressedSize(),
                                                         JVectorVersionUtil.LIVE_PQ_CLUSTERS, builders, options);
            }
            else if ("ash".equalsIgnoreCase(liveKind))
            {
                var options = new StreamingASHIndex.Options();
                options.trainingCount = Math.max(trainingVectors, 0);
                int bits;
                AsymmetricHashing model = null;
                if (ashCodes)
                {
                    // ASH codes are written to disk: the model is trained (ITQ), and a segment needs codes even when
                    // the index never reached its training count, so it trains at flush on the vectors it has. It
                    // starts from the newest on-disk ASH model, else the previous memtable index's.
                    options.finishModelAtFlush = true;
                    bits = ashEncodedBits(indexConfig, dimension);
                    var onDisk = getAshIfPresent(context);
                    if (onDisk != null && onDisk.similarityFunction() == similarityFunction)
                        model = onDisk;
                }
                else
                {
                    // Experimental: a random projection fixed after the cold start, so the graph is built as rows arrive
                    options.finishModelAtFlush = finishModelAtFlush;
                    options.optimizer = AsymmetricHashing.RANDOM;
                    bits = ashEncodedBits(indexConfig, dimension);
                }
                // else start from the previous memtable index's model when it has the same settings
                Object previous = context.getLiveIndexModel();
                if (model == null && previous instanceof AsymmetricHashing
                    && ((AsymmetricHashing) previous).encodedBits == bits
                    && ((AsymmetricHashing) previous).bitsPerDimension == indexConfig.getBitsPerDim()
                    && ((AsymmetricHashing) previous).similarityFunction() == similarityFunction)
                    model = (AsymmetricHashing) previous;
                liveModel = model;
                liveIndex = model != null
                            ? StreamingASHIndex.withModel(vectorValues, model, builders, options)
                            : StreamingASHIndex.coldStart(vectorValues, similarityFunction, bits, indexConfig.getBitsPerDim(), builders, options);
            }
            else
            {
                // Affine INT8 starts from the model of the column's previous memtable index, when there is one
                // (none after a restart), and otherwise fixes its mean from its own first vectors
                var options = new StreamingAffineInt8Index.Options();
                options.trainingCount = Math.max(trainingVectors, 0);
                options.finishModelAtFlush = finishModelAtFlush;
                Object previous = context.getLiveIndexModel();
                StreamingAffineInt8Index.Model model = previous instanceof StreamingAffineInt8Index.Model
                                                       && ((StreamingAffineInt8Index.Model) previous).similarityFunction() == similarityFunction
                                                       ? (StreamingAffineInt8Index.Model) previous : null;
                liveModel = model;
                liveIndex = model != null
                            ? StreamingAffineInt8Index.withModel(vectorValues, model, builders, options)
                            : StreamingAffineInt8Index.coldStart(vectorValues, similarityFunction, builders, options);
            }
        }
        else
        {
            liveModel = null;
            liveIndex = null;
            builder = new GraphIndexBuilder(vectorValues, similarityFunction, maxDegree, beamWidth, overflow, alpha, hierarchy);
        }
        searchers = ThreadLocal.withInitial(() -> new GraphSearcherAccessManager(new GraphSearcher(builder().getGraph())));
    }

    public int size()
    {
        return vectorValues.size();
    }

    /** The graph builder: the live index's or this index's own. */
    private GraphIndexBuilder builder()
    {
        return liveIndex != null ? liveIndex.builder() : builder;
    }

    /** The model this index's live index started from; null when it started cold, and for full-precision indexes. */
    @VisibleForTesting
    public Object liveIndexStartModel()
    {
        return liveModel;
    }

    /**
     * The mean of the vectors added to the live index, which it keeps as they arrive, so NVQ needs no pass over the
     * vectors at flush; null without a live index or vectors.
     */
    private VectorFloat<?> liveIndexVectorMean()
    {
        if (liveIndex instanceof StreamingAffineInt8Index)
            return ((StreamingAffineInt8Index) liveIndex).mean();
        if (liveIndex instanceof StreamingASHIndex)
            return ((StreamingASHIndex) liveIndex).mean();
        if (liveIndex instanceof StreamingPQIndex)
            return ((StreamingPQIndex) liveIndex).mean();
        return null;
    }

    /**
     * Stops the live index's background work (training, encoding), which reads the memtable's vectors; called before
     * the memtable is discarded and frees them.
     */
    public void closeLiveIndex()
    {
        if (liveIndex != null)
            liveIndex.close();
    }

    /** Whether this index builds its graph with compressed codes and reranks with full precision. */
    @VisibleForTesting
    public boolean hasCompressedLiveIndex()
    {
        return liveIndex != null;
    }

    /**
     * The number of distinct vectors that keep their own full-precision copy: every vector, unless the memtable keeps
     * values in place, in which case only those whose stored cell was not found (or whose write has not completed).
     */
    @VisibleForTesting
    public int vectorsHoldingCopies()
    {
        return memtableVectors != null ? memtableVectors.vectorsHoldingCopies() : vectorValues.size();
    }

    /**
     * Whether a search of the live graph can reach {@code vector}'s node from the entry node. Concurrent inserts can
     * leave a node no other node links to until the graph is cleaned up at flush; a cold live index scores every
     * vector, so all of them are reachable.
     */
    @VisibleForTesting
    public boolean isReachable(VectorFloat<?> vector) throws IOException
    {
        int ordinal = getOrdinal(vector);
        if (ordinal < 0)
            return true;
        var graph = builder().getGraph();
        try (var view = graph.getView())
        {
            var entry = view.entryNode();
            if (entry == null)
                return false;
            var seen = new BitSet();
            var queue = new ArrayDeque<Integer>();
            seen.set(entry.node);
            queue.add(entry.node);
            while (!queue.isEmpty())
            {
                int node = queue.poll();
                if (node == ordinal)
                    return true;
                for (var neighbors = view.getNeighborsIterator(0, node); neighbors.hasNext(); )
                {
                    int next = neighbors.nextInt();
                    if (!seen.get(next))
                    {
                        seen.set(next);
                        queue.add(next);
                    }
                }
            }
            return false;
        }
    }

    public boolean isEmpty()
    {
        return postingsMap.values().stream().allMatch(VectorPostings::isEmpty);
    }

    /**
     * @return the ordinal of the vector in the graph, or -1 if the vector is not in the graph
     */
    public int getOrdinal(VectorFloat<?> vector)
    {
        VectorPostings<T> postings = postingsMap.get(mapKey(vector));
        // There is a small race from when the postings list is created to when it is assigned an ordinal,
        // so we do not assert that the ordinal is set here
        return postings == null ? -1 : postings.getOrdinal(false);
    }

    /**
     * @return the incremental bytes used by adding the given vector to the index
     */
    public long add(ByteBuffer term, T key)
    {
        assert term != null && term.remaining() != 0;

        var vector = vts.createFloatVector(serializer.deserializeFloatArray(term));
        // Validate the vector.  Almost always, this is called at insert time (which sets invalid behavior to FAIL,
        // resulting in the insert being aborted if the vector is invalid), or while writing out an sstable
        // from flush or compaction (which sets invalid behavior to IGNORE, since we can't just rip existing data out of
        // the table).
        //
        // However, it's also possible for this to be called during commitlog replay if the node previously crashed
        // AFTER processing CREATE INDEX, but BEFORE flushing active memtables.  Commitlog replay will then follow
        // the normal insert code path, (which would set behavior to FAIL) so we special-case it here; see VECTOR-269.
        var behavior = invalidVectorBehavior;
        if (!StorageService.instance.isInitialized())
            behavior = InvalidVectorBehavior.IGNORE; // we're replaying the commitlog so force IGNORE
        if (behavior == InvalidVectorBehavior.IGNORE)
        {
            try
            {
                VectorValidation.validateIndexable(vector, similarityFunction);
            }
            catch (InvalidRequestException e)
            {
                if (StorageService.instance.isInitialized())
                    logger.trace("Ignoring invalid vector during index build against existing data: {}", (Object) e);
                else
                    logger.trace("Ignoring invalid vector during commitlog replay: {}", (Object) e);
                return 0;
            }
        }
        else
        {
            assert behavior == InvalidVectorBehavior.FAIL;
            VectorValidation.validateIndexable(vector, similarityFunction);
        }

        var bytesUsed = 0L;

        // Store a cached reference to the vector for brute force computations later. There is a small race
        // condition here: if inserts for the same PrimaryKey add different vectors, vectorsByKey might
        // become out of sync with the graph.
        // An index that reads the memtable's vectors keys its maps and its vector store with one MemtableVector per
        // distinct vector, which reads the memtable's stored cell once the write completes.
        VectorFloat<?> stored = vector;
        if (memtableVectors != null)
        {
            var lookup = new MemtableVector(vector);
            VectorFloat<?> existing = existingKey(lookup);
            stored = existing != null ? existing : lookup;
        }

        if (vectorsByKey != null)
        {
            vectorsByKey.put(key, stored);
            // The size of the entries themselves are counted below, so just count the two extra references
            bytesUsed += RamUsageEstimator.NUM_BYTES_OBJECT_REF * 2L;
        }

        VectorPostings<T> postings = postingsMap.get(stored);
        // if the vector is already in the graph, all that happens is that the postings list is updated
        // otherwise, we add the vector in this order:
        // 1. to the postingsMap
        // 2. to the vectorValues
        // 3. to the graph
        // This way, concurrent searches of the graph won't see the vector until it's visible
        // in the other structures as well.
        if (postings == null)
        {
            postings = new VectorPostings<>(key);
            // since we are using ConcurrentSkipListMap, it is NOT correct to use computeIfAbsent here
            if (postingsMap.putIfAbsent(stored, postings) == null)
            {
                // we won the race to add the new entry; assign it an ordinal and add to the other structures
                int ordinal = nextOrdinal.getAndIncrement();
                postings.setOrdinal(ordinal);
                bytesUsed += RamEstimation.concurrentHashMapRamUsed(1); // the new posting Map entry
                if (memtableVectors != null)
                {
                    bytesUsed += memtableVectors.add(ordinal, (MemtableVector) stored);
                    awaitStoredCell((MemtableVector) stored, key);
                }
                else
                {
                    bytesUsed += ((ConcurrentVectorValues) vectorValues).add(ordinal, vector);
                }
                bytesUsed += postings.ramBytesUsed();
                var success = postingsByOrdinal.compareAndPut(ordinal, null, postings);
                assert success : "postingsByOrdinal already contains an entry for ordinal " + ordinal;
                bytesUsed += liveIndex != null ? liveIndex.add(ordinal) : builder.addGraphNode(ordinal, vector);
                if (liveIndex instanceof StreamingASHIndex)
                    bytesUsed += ((StreamingASHIndex) liveIndex).takeNativeBytes();

                // If necessary, check if the vector is unit length.
                if (!sourceModel.hasKnownUnitLengthVectors() && allVectorsAreUnitLength)
                    if (!(Math.abs(VectorUtil.dotProduct(vector, vector) - 1.0f) < 0.01))
                        allVectorsAreUnitLength = false;

                return bytesUsed;
            }
            else
            {
                postings = postingsMap.get(stored);
                // another write added the same vector first; point this key at its entry
                if (memtableVectors != null && vectorsByKey != null)
                    vectorsByKey.put(key, existingKey(stored));
            }
        }
        // postings list already exists, just add the new key (if it's not already in the list)
        if (postings.add(key))
        {
            bytesUsed += postings.bytesPerPosting();
        }

        return bytesUsed;
    }

    public Collection<T> keysFromOrdinal(int node)
    {
        return postingsByOrdinal.get(node).getPostings();
    }

    public VectorFloat<?> vectorForKey(T key)
    {
        if (vectorsByKey == null)
            throw new IllegalStateException("vectorsByKey is not initialized");
        VectorFloat<?> vector = vectorsByKey.get(key);
        // callers score the vector, which needs a vector of the provider's own type
        return vector instanceof MemtableVector ? ((MemtableVector) vector).vector() : vector;
    }

    public void remove(ByteBuffer term, T key)
    {
        assert term != null && term.remaining() != 0;

        var rawVector = serializer.deserializeFloatArray(term);
        VectorFloat<?> v = vts.createFloatVector(rawVector);
        var postings = postingsMap.get(mapKey(v));
        if (postings == null)
        {
            // it's possible for this to be called against a different memtable than the one
            // the value was originally added to, in which case we do not expect to find
            // the key among the postings for this vector
            return;
        }

        hasDeletions = true;
        postings.remove(key);
        if (vectorsByKey != null)
        {
            // On updates to a row, we call add then remove, so we must pass the key's value to ensure we only remove
            // the deleted vector from vectorsByKey. An index keyed by MemtableVector holds its own object, equal to v
            // in content.
            VectorFloat<?> current = memtableVectors == null ? v : vectorsByKey.get(key);
            if (current != null && (memtableVectors == null || MemtableVector.compare((MemtableVector) current, (MemtableVector) mapKey(v)) == 0))
                vectorsByKey.remove(key, current);
        }
    }

    /** The postings map's key for a vector: a MemtableVector for an index that reads the memtable's vectors. */
    private VectorFloat<?> mapKey(VectorFloat<?> vector)
    {
        return memtableVectors == null || vector instanceof MemtableVector ? vector : new MemtableVector(vector);
    }

    /** The postings map's key already held for a vector with the same floats, or null. */
    private VectorFloat<?> existingKey(VectorFloat<?> vector)
    {
        var map = (ConcurrentSkipListMap<VectorFloat<?>, VectorPostings<T>>) postingsMap;
        VectorFloat<?> key = mapKey(vector);
        VectorFloat<?> candidate = map.ceilingKey(key);
        return candidate != null && map.comparator().compare(candidate, key) == 0 ? candidate : null;
    }

    // Vectors that this thread's current write added to memtable indexes that read the memtable's vectors, attached to
    // the memtable's stored cells once the write completes (see attachStoredCells)
    private static final ThreadLocal<List<Runnable>> pendingStoredCells = ThreadLocal.withInitial(ArrayList::new);
    // Whether a memtable index has read the memtable's vectors since startup; until one does, writes skip the
    // stored-cell work below, so full-precision memtable indexes (the fp setting) add none
    private static volatile boolean readsStoredCells;

    private void awaitStoredCell(MemtableVector vector, T key)
    {
        if (!(key instanceof PrimaryKey))
            return;
        PrimaryKey primaryKey = (PrimaryKey) key;
        pendingStoredCells.get().add(() -> {
            Clustering<?> clustering = column.isStatic() ? Clustering.STATIC_CLUSTERING : primaryKey.clustering();
            long released = memtableVectors.attach(vector, memtable.getStoredCellValue(primaryKey.partitionKey(), clustering, column));
            // the incoming copy was charged to the memtable when added; return it now that the stored copy is read
            if (released > 0)
                memtable.markExtraOnHeapUsed(-released, null);
        });
    }

    /**
     * Points the vectors that this thread's write added to memtable indexes at the memtable's stored cells. Called once
     * the write completes, after the memtable has stored its cells (also when the write failed, in which case a cell
     * that was not stored is not found and its vector keeps its own copy).
     */
    public static void attachStoredCells()
    {
        if (!readsStoredCells)
            return;
        List<Runnable> pending = pendingStoredCells.get();
        if (pending.isEmpty())
            return;
        try
        {
            for (Runnable attach : pending)
                attach.run();
        }
        finally
        {
            pending.clear();
        }
    }

    /** Drops attachments left by an earlier write on this thread, before a write starts; see {@link #attachStoredCells}. */
    public static void discardPendingStoredCells()
    {
        if (!readsStoredCells)
            return;
        pendingStoredCells.get().clear();
    }

    /**
     * @return an itererator over {@link PrimaryKeyWithSortKey} in the graph's {@link SearchResult} order
     */
    public CloseableIterator<SearchResult.NodeScore> search(QueryContext context, VectorFloat<?> queryVector, int limit, int rerankK, float threshold, boolean usePruning, Bits toAccept)
    {
        VectorValidation.validateIndexable(queryVector, similarityFunction);

        // search() errors out when an empty graph is passed to it
        if (vectorValues.size() == 0)
            return CloseableIterator.emptyIterator();
        // This configuration indicates rerankless search, but that is only applicable to disk search, so we set
        // rerankK to limit and otherwise ignore the setting.
        if (rerankK <= 0)
            rerankK = limit;

        Bits bits = hasDeletions ? BitsUtil.bitsIgnoringDeleted(toAccept, postingsByOrdinal) : toAccept;
        var graphAccessManager = searchers.get();
        var searcher = graphAccessManager.get();
        searcher.usePruning(usePruning);
        var view = builder().getGraph().getView();
        searcher.setView(view);
        if (view.entryNode() == null)
        {
            // the graph's first insert has not completed: there is nothing to search, or to resume
            graphAccessManager.release();
            return CloseableIterator.emptyIterator();
        }
        try
        {
            var ssf = liveIndex != null ? liveIndex.searchScoreProviderFor(queryVector)
                                        : DefaultSearchScoreProvider.exact(queryVector, similarityFunction, vectorValues);
            long start = nanoTime();
            var result = searcher.search(ssf, limit, rerankK, threshold, Float.NEGATIVE_INFINITY, bits);
            long elapsed = nanoTime() - start;
            Tracing.trace("ANN search for {}/{} (usePruning: {}) visited {} nodes, reranked {} to return {} results from {}",
                          limit, rerankK, usePruning, result.getVisitedCount(), result.getRerankedCount(), result.getNodes().length, source);
            columnQueryMetrics.onSearchResult(result, elapsed, false);
            context.addAnnGraphSearchLatency(elapsed);
            if (threshold > 0)
            {
                // Threshold based searches do not support resuming the search.
                graphAccessManager.release();
                return CloseableIterator.wrap(Arrays.stream(result.getNodes()).iterator());
            }
            return new AutoResumingNodeScoreIterator(searcher, graphAccessManager, result, context, columnQueryMetrics, visited -> {}, limit, rerankK, true, source);
        }
        catch (Throwable t)
        {
            // If we don't release it, we'll never be able to aquire it, so catch and rethrow Throwable.
            graphAccessManager.forceRelease();
            throw t;
        }
    }

    /**
     * Prepare for flushing by doing a bunch of housekeeping:
     * 1. Compute row ids for each vector in the postings map
     * 2. Remove any vectors that are no longer in use and populate `deletedOrdinals`, including for range deletions
     * 3. Return true if the caller should proceed to invoke flush, or false if everything was deleted
     * <p>
     * This is split out from flush per se because of (3); we don't want to flush empty
     * index segments, but until we do (1) and (2) we don't know if the segment is empty.
     */
    public boolean preFlush(ToIntFunction<T> postingTransformer)
    {
        // fix the live index's model: finish a training under way, or train now with finishModelAtFlush
        if (liveIndex != null)
            liveIndex.prepareForFlush();
        // no vectors are added from here on, so the model is final: the next memtable index starts from it (for
        // Affine INT8, the mean this one started from combined with the mean of its own vectors)
        Object model = liveIndex instanceof StreamingAffineInt8Index ? ((StreamingAffineInt8Index) liveIndex).model()
                       : liveIndex instanceof StreamingASHIndex ? ((StreamingASHIndex) liveIndex).model()
                       : liveIndex instanceof StreamingPQIndex ? ((StreamingPQIndex) liveIndex).model()
                       : null;
        if (model != null)
            context.setLiveIndexModel(model);
        var it = postingsMap.entrySet().iterator();
        while (it.hasNext()) {
            var entry = it.next();
            var vp = entry.getValue();
            vp.computeRowIds(postingTransformer);
            if (vp.isEmpty() || vp.shouldAppendDeletedOrdinal())
                deletedOrdinals.add(vp.getOrdinal());
        }
        return deletedOrdinals.size() < builder().getGraph().size();
    }

    public SegmentMetadata.ComponentMetadataMap flush(IndexComponents.ForWrite perIndexComponents) throws IOException
    {
        var builder = builder();
        int nInProgress = builder.insertsInProgress();
        assert nInProgress == 0 : String.format("Attempting to write graph while %d inserts are in progress", nInProgress);
        assert nextOrdinal.get() == builder.getGraph().size() : String.format("nextOrdinal %d != graph size %d -- ordinals should be sequential",
                                                                              nextOrdinal.get(), builder.getGraph().size());
        assert vectorValues.size() == builder.getGraph().size() : String.format("vector count %d != graph size %d",
                                                                                vectorValues.size(), builder.getGraph().size());
        logger.debug("Writing graph with {} rows and {} distinct vectors", postingsMap.values().stream().mapToInt(VectorPostings::size).sum(), vectorValues.size());

        // compute the remapping of old ordinals to new (to fill in holes from deletion and/or to create a
        // closer correspondance to rowids, simplifying postings lookups later)
        Version version = perIndexComponents.version();
        V5VectorPostingsWriter.RemappedPostings remappedPostings;
        if (V5OnDiskFormat.writeV5VectorPostings(version))
        {
            // remove postings corresponding to marked-deleted vectors
            var it = postingsMap.entrySet().iterator();
            while (it.hasNext()) {
                var entry = it.next();
                var vp = entry.getValue();
                if (deletedOrdinals.contains(vp.getOrdinal()))
                    it.remove();
            }

            assert postingsMap.keySet().size() + deletedOrdinals.size() == vectorValues.size()
            : String.format("postings map entry count %d + deleted count %d != vector count %d",
                            postingsMap.keySet().size(), deletedOrdinals.size(), vectorValues.size());
            // remove deleted ordinals from the graph.  this is not done at remove() time, because the same vector
            // could be added back again, "undeleting" the ordinal, and the concurrency gets tricky
            deletedOrdinals.stream().parallel().forEach(builder::markNodeDeleted);
            deletedOrdinals.clear();
            builder.cleanup();
            remappedPostings = V5VectorPostingsWriter.remapForMemtable(postingsMap, version);
        }
        else
        {
            assert postingsMap.keySet().size() == vectorValues.size() : String.format("postings map entry count %d != vector count %d",
                                                                                      postingsMap.keySet().size(), vectorValues.size());
            builder.cleanup();
            remappedPostings = V2VectorPostingsWriter.remapForMemtable(postingsMap, !deletedOrdinals.isEmpty());
        }

        OrdinalMapper ordinalMapper = remappedPostings.ordinalMapper;

        IndexComponent.ForWrite termsDataComponent = perIndexComponents.addOrGet(IndexComponentType.TERMS_DATA);
        var indexFile = termsDataComponent.file();
        long termsOffset = SAICodecUtils.headerSize();
        if (indexFile.exists())
            termsOffset += indexFile.length();
        var codesComponent = writesAshCodes(context, version) ? IndexComponentType.ASH : IndexComponentType.PQ;
        try (var pqOutput = perIndexComponents.addOrGet(codesComponent).openOutput(true);
             var postingsOutput = perIndexComponents.addOrGet(IndexComponentType.POSTING_LISTS).openOutput(true))
        {
            SAICodecUtils.writeHeader(pqOutput);
            SAICodecUtils.writeHeader(postingsOutput);

            // Write fused unless we don't meet some criteria (will be determined in the writePQ method)
            boolean writeFusedPQ = JVectorVersionUtil.shouldWriteFused(version);

            // compute and write PQ, or write the ASH codes the index kept
            long pqOffset = pqOutput.getFilePointer();
            VectorCompressor<?> compressor = null;
            if (codesComponent == IndexComponentType.ASH)
                compressor = writeAsh(pqOutput.asSequentialWriter(), remappedPostings, version);
            else
                compressor = writePQ(pqOutput.asSequentialWriter(), remappedPostings, version, writeFusedPQ);
            long pqLength = pqOutput.getFilePointer() - pqOffset;

            // write postings
            long postingsOffset = postingsOutput.getFilePointer();
            long postingsPosition;
            if (V5OnDiskFormat.writeV5VectorPostings(version))
            {
                assert deletedOrdinals.isEmpty(); // V5 format does not support recording deleted ordinals
                // an index keyed by MemtableVector looks its postings up through the memtable vectors themselves
                postingsPosition = new V5VectorPostingsWriter<T>(remappedPostings)
                                   .writePostings(postingsOutput.asSequentialWriter(),
                                                  memtableVectors != null ? memtableVectors.mapKeys() : vectorValues,
                                                  postingsMap);
            }
            else
            {
                IntUnaryOperator newToOldMapper = remappedPostings.ordinalMapper::newToOld;
                postingsPosition = new V2VectorPostingsWriter<T>(remappedPostings.structure == Structure.ONE_TO_ONE, builder.getGraph().size(), newToOldMapper)
                                   .writePostings(postingsOutput.asSequentialWriter(),
                                                  memtableVectors != null ? memtableVectors.mapKeys() : vectorValues,
                                                  postingsMap, deletedOrdinals);
            }
            long postingsLength = postingsPosition - postingsOffset;

            // NVQ is written during compaction, at the flush of a compressed memtable index, which kept the mean NVQ
            // centers on, and at the flush of an index with ASH codes, which encodes at flush anyway; other memtable
            // flushes skip it to save on compute costs
            boolean writeNvq = JVectorVersionUtil.shouldWriteNVQ(vectorValues.dimension(), version)
                               && (!forSearching || liveIndex != null || codesComponent == IndexComponentType.ASH);

            // Write the NVQ feature. We could compute this at insert time, but because the graph allows for parallel
            // insertions, it would be a bit more complicated. All vectors are in memory, so the computation to build the
            // mean vector should be pretty fast, and this path is only used when we don't have an existing
            // ProductQuantization.
            // A live index kept the mean of its vectors as they arrived, so its NVQ needs no pass over them.
            VectorFloat<?> liveMean = writeNvq ? liveIndexVectorMean() : null;
            NVQuantization nvq = !writeNvq ? null
                                 : liveMean != null ? NVQuantization.create(liveMean, NUM_SUB_VECTORS)
                                 : NVQuantization.compute(vectorValues, NUM_SUB_VECTORS);

            try (var indexWriter = createIndexWriter(indexFile, termsOffset, version, ordinalMapper, compressor, nvq);
                 var view = builder.getGraph().getView())
            {
                indexWriter.getOutput().seek(indexFile.length()); // position at the end of the previous segment before writing our own header
                SAICodecUtils.writeHeader(SAICodecUtils.toLuceneOutput(indexWriter.getOutput()), version);
                assert indexWriter.getOutput().position() == termsOffset : "termsOffset " + termsOffset + " != " + indexWriter.getOutput().position();

                // write the graph
                var start = nanoTime();
                indexWriter.write(suppliers(view, compressor, nvq, writeFusedPQ));
                SAICodecUtils.writeFooter(indexWriter.getOutput(), indexWriter.checksum());
                logger.info("Writing graph took {}ms", (nanoTime() - start) / 1_000_000);
                long termsLength = indexWriter.getOutput().position() - termsOffset;

                // write remaining footers/checksums
                SAICodecUtils.writeFooter(pqOutput);
                SAICodecUtils.writeFooter(postingsOutput);

                // add components to the metadata map
                return createMetadataMap(termsOffset, termsLength, postingsOffset, postingsLength, codesComponent, pqOffset, pqLength);
            }
        }
    }

    /**
     * Page size that graph records are aligned to on JVector file format 7 and later; JVector pads the graph's
     * header so its records line up with the pages of the whole file.
     */
    static final int GRAPH_PAGE_BYTES = 4096;

    private RandomAccessOnDiskGraphIndexWriter createIndexWriter(File indexFile, long termsOffset, Version version, OrdinalMapper ordinalMapper, VectorCompressor<?> compressor, NVQuantization nvq) throws IOException
    {
        // A graph built for searching is a memtable's, written at memtable flush with the flush settings. The others are
        // built from sstables (compaction, index build, streaming) and use compaction's settings, as CompactionGraph does.
        // As in CompactionGraph, JVector gets the local file: the parallel writer opens an AsynchronousFileChannel on
        // this path, which a non-local file system provider may not support for writes.
        var path = indexFile.toJavaIOFile().toPath();
        int parallelThreads = forSearching ? parallelFlushThreads() : CompactionGraph.PARALLEL_ENCODING_WRITING_NUM_THREADS;
        boolean parallelDirectBuffers = forSearching ? parallelFlushDirectBuffers() : CompactionGraph.PARALLEL_ENCODING_WRITING_USE_DIRECT_BUFFERS;
        var indexWriterBuilder = (useParallelWriter(forSearching)
                                  ? new OnDiskParallelGraphIndexWriter.Builder(builder().getGraph(), path)
                                    .withStartOffset(termsOffset)
                                    .withParallelWorkerThreads(parallelThreads)
                                    .withExecutor(forSearching ? parallelFlushWriterPool() : null)
                                    .withParallelDirectBuffers(parallelDirectBuffers)
                                  : new OnDiskGraphIndexWriter.Builder(builder().getGraph(), path).withStartOffset(termsOffset))
            .withVersion(version.onDiskFormat().jvectorFileFormatVersion())
            .withMapper(ordinalMapper)
            .with(nvq != null ? new NVQ(nvq) : new InlineVectors(vectorValues.dimension()));
        if (version.onDiskFormat().jvectorFileFormatVersion() >= 7)
            indexWriterBuilder.withPageAlignment(GRAPH_PAGE_BYTES);

        // the fused codes are laid out for the degree the graph was built with
        int maxDegree = builder().getGraph().getDegree(0);
        if (compressor instanceof ProductQuantization && JVectorVersionUtil.shouldWriteFused(version))
            indexWriterBuilder.with(new FusedPQ(maxDegree, (ProductQuantization) compressor));
        else if (compressor instanceof AsymmetricHashing && JVectorVersionUtil.shouldWriteFused(version))
            indexWriterBuilder.with(new FusedASH(maxDegree, (AsymmetricHashing) compressor));

        var writer = indexWriterBuilder.build();
        recordGraphWriter(writer, parallelThreads, parallelDirectBuffers);
        return writer;
    }

    static void recordGraphWriter(RandomAccessOnDiskGraphIndexWriter writer, int parallelThreads, boolean parallelDirectBuffers)
    {
        lastParallelWriterThreads = parallelThreads;
        lastParallelWriterDirectBuffers = parallelDirectBuffers;
        lastGraphWriterClass = writer.getClass();
    }

    /** Whether memtable indexes of {@code version} build their graphs with compressed codes, as configured now. */
    public static boolean usesCompressedLiveIndex(Version version)
    {
        return !"fp".equalsIgnoreCase(CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.getString())
               && V5OnDiskFormat.writeV5VectorPostings(version);
    }

    /** Whether to write with the parallel writer: the flush setting for a memtable's graph, else compaction's. */
    static boolean useParallelWriter(boolean memtableGraph)
    {
        return memtableGraph ? PARALLEL_FLUSH_WRITING : CompactionGraph.PARALLEL_ENCODING_WRITING;
    }

    /**
     * The number of threads shared by the parallel writes of all memtable flushes: flush.num_threads, by default half the
     * available processors, and at least 1.
     */
    @VisibleForTesting
    static int parallelFlushThreads()
    {
        return Math.max(1, CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS
                           .getInt(FBUtilities.getAvailableProcessors() / 2));
    }

    /**
     * The pool that runs the parallel writes of all memtable flushes, created on first use. Flushes write from their own
     * threads, never from this pool's, so a write cannot wait on tasks queued behind it. The writers do not shut it down.
     */
    @VisibleForTesting
    public static ExecutorPlus parallelFlushWriterPool()
    {
        return ParallelFlushWriterPool.INSTANCE;
    }

    private static class ParallelFlushWriterPool
    {
        private static final ExecutorPlus INSTANCE = executorFactory().pooled("VectorFlushGraphWriter", parallelFlushThreads());
    }

    /** Whether the parallel writer uses direct buffers at memtable flush: the flush setting if set, else compaction's. */
    @VisibleForTesting
    static boolean parallelFlushDirectBuffers()
    {
        return CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS
               .getBoolean(CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS
                           .getBoolean(CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS.getBoolean()));
    }

    static SegmentMetadata.ComponentMetadataMap createMetadataMap(long termsOffset, long termsLength, long postingsOffset, long postingsLength,
                                                                  IndexComponentType codesComponent, long pqOffset, long pqLength)
    {
        SegmentMetadata.ComponentMetadataMap metadataMap = new SegmentMetadata.ComponentMetadataMap();
        metadataMap.put(IndexComponentType.TERMS_DATA, -1, termsOffset, termsLength, Map.of());
        metadataMap.put(IndexComponentType.POSTING_LISTS, -1, postingsOffset, postingsLength, Map.of());
        Map<String, String> vectorConfigs = Map.of("SEGMENT_ID", ByteBufferUtil.bytesToHex(ByteBuffer.wrap(StringHelper.randomId())));
        metadataMap.put(codesComponent, -1, pqOffset, pqLength, vectorConfigs);
        return metadataMap;
    }

    private EnumMap<FeatureId, IntFunction<Feature.State>> suppliers(ImmutableGraphIndex.View view, VectorCompressor<?> compressor, NVQuantization nvq, boolean writeFusedPQ)
    {
        var features = new EnumMap<FeatureId, IntFunction<Feature.State>>(FeatureId.class);

        // We either write NVQ or inline (full precision) vectors in the graph. nvq is null when it is not enabled.
        if (nvq != null)
            features.put(FeatureId.NVQ_VECTORS, nodeId -> new NVQ.State(nvq.encode(vectorValues.getVector(nodeId))));
        else
            features.put(FeatureId.INLINE_VECTORS, nodeId -> new InlineVectors.State(vectorValues.getVector(nodeId)));

        if (compressor instanceof ProductQuantization && writeFusedPQ)
        {
            // This block is an extension of an already present design that limits the PQ computation and encoding
            // to one index at a time -- goal during flush is to evict from memory ASAP so better to do the PQ build
            // (in parallel) one at a time. We have https://github.com/riptano/cndb/issues/12110 to encode the
            // PQ iteratively, but since that isn't implemented, we keep the same, fairly brittle pattern.
            final PQVectors pqVectors;
            synchronized (CassandraOnHeapGraph.class)
            {
                // Note: the features implementation expects the pqVectors to be addressable on their old ordinal
                // index, so we use the original vectorValues as the source without performing any remapping.
                pqVectors = (PQVectors) compressor.encodeAll(vectorValues);
            }
            features.put(FeatureId.FUSED_PQ, nodeId -> new FusedPQ.State(view, pqVectors::get, nodeId));
        }
        else if (compressor instanceof AsymmetricHashing)
        {
            // writeAsh returns the model only for fused codes. A live ASH index with a model holds every node's code at
            // its ordinal; otherwise (the fp setting, an experimental live index without a model) they are encoded now,
            // as PQ does above.
            var liveCodes = liveAshCodes();
            if (liveCodes != null)
            {
                features.put(FeatureId.FUSED_ASH, nodeId -> new FusedASH.State(view, liveCodes::get, nodeId));
            }
            else
            {
                var codes = CompactionGraph.encodeAsh((AsymmetricHashing) compressor, vectorValues);
                features.put(FeatureId.FUSED_ASH, nodeId -> new FusedASH.State(view, codes, nodeId));
            }
        }

        return features;
    }

    /**
     * Whether the index writes ASH codes to components of {@code version}, in their own component in place of PQ: it
     * has ASH quantization and the version writes the ASH component.
     */
    public static boolean writesAshCodes(IndexContext context, Version version)
    {
        return context.isVector()
               && version.onDiskFormat().perIndexComponentTypes(context).contains(IndexComponentType.ASH);
    }

    /** The size of the ASH codes of an index of vectors of {@code dimension} dimensions, header included. */
    static int ashEncodedBits(IndexWriterConfig config, int dimension)
    {
        return AsymmetricHashing.HEADER_BITS + config.getBitsPerDim() * config.getQuantizedDims(dimension);
    }

    /**
     * The ASH model of the newest flushed segment that has one with this index's code size and bits per dimension, so
     * a new memtable index or a compaction starts from it instead of training its own; null if there is none.
     */
    public static AsymmetricHashing getAshIfPresent(IndexContext indexContext)
    {
        var config = indexContext.getIndexWriterConfig();
        int encodedBits = ashEncodedBits(config, ((VectorType<?>) indexContext.getValidator()).dimension);
        var view = indexContext.getReferencedView(TimeUnit.SECONDS.toNanos(5));
        if (view == null)
        {
            logger.warn("Unable to get view of already built indexes for {}", indexContext);
            return null;
        }

        try
        {
            var indexes = new ArrayList<>(view.getIndexes());
            indexes.sort(Comparator.comparing(SSTableIndex::getSSTable, CompactionSSTable.maxTimestampDescending));
            for (SSTableIndex index : indexes)
            {
                for (Segment segment : index.getSegments())
                {
                    var graph = ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph;
                    if (graph.getCompression().type != CompressionType.ASH)
                        continue;
                    var model = graph.getAsh();
                    if (model.encodedBits == encodedBits && model.bitsPerDimension == config.getBitsPerDim())
                        return model;
                }
            }
            return null;
        }
        finally
        {
            view.release();
        }
    }

    /**
     * Writes the ASH model and codes, in new-ordinal order: those a live ASH index kept ({@link #preFlush} left every
     * vector encoded with one model, trained then if the index had none), else ones encoded with the flush model
     * ({@link #ashModelForFlush}). With fused codes, which the graph holds with each node's
     * neighbors, only the model is written, and it is returned for the graph writer; otherwise returns null.
     */
    private AsymmetricHashing writeAsh(SequentialWriter writer, V5VectorPostingsWriter.RemappedPostings remapped, Version version) throws IOException
    {
        MutableASHVectors liveCodes = liveAshCodes();
        CompressedVectors codes = liveCodes;
        AsymmetricHashing ash = liveCodes != null ? liveCodes.getCompressor() : ashModelForFlush();
        writePqHeader(writer, allVectorsAreUnitLength, CompressionType.ASH, version);
        int format = version.onDiskFormat().jvectorFileFormatVersion();
        if (JVectorVersionUtil.shouldWriteFused(version))
        {
            ash.write(writer, format);
            return ash;
        }
        if (codes == null)
            codes = CompactionGraph.encodeAsh(ash, vectorValues);
        codes.write(writer, format, newToOld(remapped));
        return null;
    }

    /** The codes of a live ASH index, or null if there is none or it has no model. */
    private MutableASHVectors liveAshCodes()
    {
        return liveIndex instanceof StreamingASHIndex ? ((StreamingASHIndex) liveIndex).codes() : null;
    }

    /**
     * The ASH model a full-precision memtable index (the fp setting) encodes its vectors with at flush, as PQ flushes
     * do: the newest flushed model of the index's code size, else one trained on the memtable's vectors.
     */
    private AsymmetricHashing ashModelForFlush() throws IOException
    {
        var onDisk = getAshIfPresent(context);
        if (onDisk != null && onDisk.similarityFunction() == similarityFunction)
            return onDisk;
        return CompactionGraph.trainAsh(vectorValues, context, similarityFunction);
    }

    /**
     * Return the best previous CompressedVectors for this column that matches the `matcher` predicate.
     * "Best" means the most recent one that hits the row count target of {@link ProductQuantization#MAX_PQ_TRAINING_SET_SIZE},
     * or the one with the most rows if none are larger than that.
     */
    public static PqInfo getPqIfPresent(IndexContext indexContext, Function<VectorCompression, Boolean> matcher)
    {
        // Retrieve the first compressed vectors for a segment with at least MAX_PQ_TRAINING_SET_SIZE rows
        // or the one with the most rows if none reach that size
        var view = indexContext.getReferencedView(TimeUnit.SECONDS.toNanos(5));
        if (view == null)
        {
            logger.warn("Unable to get view of already built indexes for {}", indexContext);
            return null;
        }

        try
        {
            var indexes = new ArrayList<>(view.getIndexes());
            indexes.sort(Comparator.comparing(SSTableIndex::getSSTable, CompactionSSTable.maxTimestampDescending));

            PqInfo cvi = null;
            long maxRows = 0;
            for (SSTableIndex index : indexes)
            {
                for (Segment segment : index.getSegments())
                {
                    if (segment.metadata.numRows < maxRows)
                        continue;

                    var searcher = (V2VectorIndexSearcher) segment.getIndexSearcher();
                    var cv = searcher.getCompression();
                    if (matcher.apply(cv))
                    {
                        // We can exit now because we won't find a better candidate
                        var candidate = new PqInfo(searcher.getPQ(), searcher.containsUnitVectors(), segment.metadata.numRows);
                        if (segment.metadata.numRows >= ProductQuantization.MAX_PQ_TRAINING_SET_SIZE)
                            return candidate;

                        cvi = candidate;
                        maxRows = segment.metadata.numRows;
                    }
                }
            }
            return cvi;
        }
        finally
        {
            view.release();
        }
    }

    private VectorCompressor<?> writePQ(SequentialWriter writer, V5VectorPostingsWriter.RemappedPostings remapped, Version version, boolean writeFusedPQ) throws IOException
    {
        var preferredCompression = context.getIndexWriterConfig().getPreferredCompression(vectorValues.dimension());

        // Build encoder and compress vectors
        VectorCompressor<?> compressor = null; // will be null if we can't compress
        CompressedVectors cv = null;
        CompressedVectors liveCodes = null; // the live PQ index's codes, when they were made with compressor
        // limit the PQ computation and encoding to one index at a time -- goal during flush is to
        // evict from memory ASAP so better to do the PQ build (in parallel) one at a time
        synchronized (CassandraOnHeapGraph.class)
        {
            // build encoder (expensive for PQ)
            if (preferredCompression.type == CompressionType.PRODUCT_QUANTIZATION)
            {
                var pqi = getPqIfPresent(context, preferredCompression::equals);
                compressor = computeOrRefineFrom(pqi, preferredCompression);
            }
            assert !vectorValues.isValueShared();
            // encode (compress) the vectors to save, unless a live PQ index already holds their codes for this PQ
            if (compressor != null && !writeFusedPQ)
            {
                liveCodes = liveCodesFor(compressor);
                if (liveCodes == null)
                    cv = compressor.encodeAll(new RemappedVectorValues(remapped, remapped.maxNewOrdinal, vectorValues));
            }
        }

        var actualType = compressor == null ? CompressionType.NONE : preferredCompression.type;
        writePqHeader(writer, allVectorsAreUnitLength, actualType, version);
        if (actualType == CompressionType.NONE)
            return null;

        int format = version.onDiskFormat().jvectorFileFormatVersion();
        if (writeFusedPQ)
        {
            compressor.write(writer, format);
            return compressor;
        }

        // save (outside the synchronized block, this is io-bound not CPU)
        if (liveCodes != null)
            liveCodes.write(writer, format, newToOld(remapped));
        else
            cv.write(writer, format);
        return null; // Don't need compressor in this case
    }

    /** The live PQ index's codes, if they were made with {@code compressor}, so a flush can write them as they are. */
    private CompressedVectors liveCodesFor(VectorCompressor<?> compressor)
    {
        if (!(liveIndex instanceof StreamingPQIndex))
            return null;
        var codes = ((StreamingPQIndex) liveIndex).codes();
        return codes != null && codes.getCompressor().equals(compressor) ? codes : null;
    }

    /** Each written ordinal's ordinal in this index, {@link OrdinalMapper#OMITTED} at gaps. */
    private static int[] newToOld(V5VectorPostingsWriter.RemappedPostings remapped)
    {
        int[] newToOld = new int[remapped.maxNewOrdinal + 1];
        for (int i = 0; i < newToOld.length; i++)
            newToOld[i] = remapped.ordinalMapper.newToOld(i);
        return newToOld;
    }

    static void writePqHeader(DataOutput writer, boolean unitVectors, CompressionType type, Version version)
    throws IOException
    {
        if (version.onDiskFormat().jvectorFileFormatVersion() >= 3)
        {
            // version and optional fields
            writer.writeInt(CassandraDiskAnn.PQ_MAGIC);
            writer.writeInt(PQVersion.V1.ordinal());
            writer.writeBoolean(unitVectors);
        }

        // write the compression type
        writer.writeByte(type.ordinal());
    }

    ProductQuantization computeOrRefineFrom(PqInfo existingInfo, VectorCompression preferredCompression)
    {
        if (existingInfo == null)
        {
            // no previous PQ, compute a new one if we have enough rows to do it
            if (vectorValues.size() < MIN_PQ_ROWS)
                return null;
            else
                return ProductQuantization.compute(vectorValues, preferredCompression.getCompressedSize(), 256, false);
        }

        // use the existing one unmodified if we either don't have enough rows to fine-tune, or
        // the existing one was built with a large enough set
        var existingPQ = existingInfo.pq;
        if (vectorValues.size() < MIN_PQ_ROWS || existingInfo.rowCount >= ProductQuantization.MAX_PQ_TRAINING_SET_SIZE)
            return existingPQ;

        // refine the existing one
        return existingPQ.refine(vectorValues);
    }

    public long ramBytesUsed()
    {
        return postingsBytesUsed() + vectorValues.ramBytesUsed()
               + (liveIndex != null ? liveIndex.ramBytesUsed() : builder.getGraph().ramBytesUsed());
    }

    private long postingsBytesUsed()
    {
        return RamEstimation.denseIntMapRamUsed(postingsByOrdinal.size())
               + 3 * RamEstimation.concurrentHashMapRamUsed(postingsMap.size()) // CSLM is much less efficient than CHM
               + postingsMap.values().stream().mapToLong(VectorPostings::ramBytesUsed).sum();
    }

    public enum InvalidVectorBehavior
    {
        IGNORE,
        FAIL
    }

    public static class PqInfo
    {
        public final ProductQuantization pq;
        /** an empty Optional indicates that the index was written with an older version that did not record this information */
        public final boolean unitVectors;
        public final long rowCount;

        public PqInfo(ProductQuantization pq, boolean unitVectors, long rowCount)
        {
            this.pq = pq;
            this.unitVectors = unitVectors;
            this.rowCount = rowCount;
        }
    }

    /** ensures that the graph is connected -- normally not necessary but it can help tests reason about the state */
    @VisibleForTesting
    public void cleanup()
    {
        builder().cleanup();
    }

    /**
     * A simple wrapper that remaps the ordinals in the vector values to the new ordinals
     */
    private static class RemappedVectorValues implements RandomAccessVectorValues
    {
        final V5VectorPostingsWriter.RemappedPostings remapped;
        final int maxNewOrdinal;
        final RandomAccessVectorValues vectorValues;

        RemappedVectorValues(V5VectorPostingsWriter.RemappedPostings remapped, int maxNewOrdinal, RandomAccessVectorValues vectorValues)
        {
            this.remapped = remapped;
            this.maxNewOrdinal = maxNewOrdinal;
            this.vectorValues = vectorValues;
        }

        @Override
        public int size()
        {
            return maxNewOrdinal + 1;
        }

        @Override
        public int dimension()
        {
            return vectorValues.dimension();
        }

        @Override
        public VectorFloat<?> getVector(int i)
        {
            var oldOrdinal = remapped.ordinalMapper.newToOld(i);
            return oldOrdinal == OrdinalMapper.OMITTED ? null : vectorValues.getVector(oldOrdinal);
        }

        @Override
        public boolean isValueShared()
        {
            return vectorValues.isValueShared();
        }

        @Override
        public RandomAccessVectorValues copy()
        {
            return new RemappedVectorValues(remapped, maxNewOrdinal, vectorValues.copy());
        }
    }
}
