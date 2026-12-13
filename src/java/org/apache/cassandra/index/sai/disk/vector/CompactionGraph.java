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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.EnumMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.disk.ByteBufferIndexWriter;
import io.github.jbellis.jvector.disk.ByteBufferReader;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.RemappedRandomAccessVectorValues;
import io.github.jbellis.jvector.graph.disk.OnDiskParallelGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.RandomAccessOnDiskGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.feature.Feature;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedASH;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.graph.disk.feature.InlineVectors;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndexWriter;
import io.github.jbellis.jvector.graph.disk.OrdinalMapper;
import io.github.jbellis.jvector.graph.disk.feature.NVQ;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.quantization.ASHVectors;
import io.github.jbellis.jvector.quantization.AsymmetricHashing;
import io.github.jbellis.jvector.quantization.CompressedVectors;
import io.github.jbellis.jvector.quantization.MutablePQVectors;
import io.github.jbellis.jvector.quantization.NVQuantization;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.quantization.VectorCompressor;
import io.github.jbellis.jvector.util.Accountable;
import io.github.jbellis.jvector.util.RamUsageEstimator;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.hash.Data;
import net.openhft.chronicle.hash.serialization.BytesReader;
import net.openhft.chronicle.hash.serialization.BytesWriter;
import net.openhft.chronicle.hash.serialization.SizeMarshaller;
import net.openhft.chronicle.map.ChronicleMap;
import net.openhft.chronicle.map.ChronicleMapBuilder;
import org.apache.cassandra.concurrent.ExecutorFactory;
import org.agrona.collections.Int2ObjectHashMap;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v2.V2VectorPostingsWriter;
import org.apache.cassandra.index.sai.disk.v5.V5OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter.Structure;
import org.apache.cassandra.index.sai.disk.vector.VectorPostings.CompactionVectorPostings;
import org.apache.cassandra.index.sai.utils.LowPriorityThreadFactory;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.concurrent.Semaphore;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.concurrent.Semaphore.newSemaphore;

import static java.lang.Math.max;
import static java.lang.Math.min;


public class CompactionGraph implements Closeable, Accountable
{
    private static final Logger logger = LoggerFactory.getLogger(CompactionGraph.class);
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();

    private static final ForkJoinPool compactionFjp = new ForkJoinPool(Runtime.getRuntime().availableProcessors(), // checkstyle: permit this instantiation
                                                                       new LowPriorityThreadFactory(),
                                                                       null,
                                                                       false);
    // see comments to JVector PhysicalCoreExecutor -- HT tends to cause contention for the SIMD units
    private static final ForkJoinPool compactionSimdPool = new ForkJoinPool(Runtime.getRuntime().availableProcessors() / 2, // checkstyle: permit this instantiation
                                                                            new LowPriorityThreadFactory(),
                                                                            null,
                                                                            false);

    @VisibleForTesting
    public static int PQ_TRAINING_SIZE = ProductQuantization.MAX_PQ_TRAINING_SET_SIZE;

    // Read by CassandraOnHeapGraph too, for graphs it builds from sstables; tests set it directly.
    public static boolean PARALLEL_ENCODING_WRITING = parallelEncodingWritingEnabled();
    static int PARALLEL_ENCODING_WRITING_NUM_THREADS = parallelEncodingWritingNumThreads();
    static boolean PARALLEL_ENCODING_WRITING_USE_DIRECT_BUFFERS = parallelEncodingWritingDirectBuffers();

    private final VectorType.VectorSerializer serializer;
    private final VectorSimilarityFunction similarityFunction;
    private final ChronicleMap<VectorFloat<?>, CompactionVectorPostings> postingsMap;
    private final IndexComponents.ForWrite perIndexComponents;
    private final IndexContext context;
    // the version of the components written, which decides what is written
    private final Version version;
    private boolean unitVectors;
    // with no ASH model given, whether the vectors are all unit length so far (the model is trained at flush)
    private final boolean checkUnitLength;
    private final int postingsEntriesAllocated;
    private final File postingsFile;
    private final File vectorsByOrdinalTmpFile;
    private final OnDiskVectorValuesWriter onDiskVectorValuesWriter;
    private final int dimension;
    private Structure postingsStructure;
    private int lastRowId = -1;
    private int rowsAdded = 0;
    private int maxOrdinal = -1; // Inclusive
    // if `useSyntheticOrdinals` is true then we use `nextOrdinal` to avoid holes, otherwise use rowId as source of ordinals
    private final boolean useSyntheticOrdinals;
    private int nextOrdinal = 0;

    // protects the fine-tuning changes (done in maybeAddVector) from addGraphNode threads
    // (and creates happens-before events so we don't need to mark the other fields volatile)
    private final ReadWriteLock trainingLock = new ReentrantReadWriteLock();
    private boolean pqFinetuned = false;
    // not final; will be updated to different objects after fine-tuning
    private VectorCompressor<?> compressor;
    private MutablePQVectors compressedVectors;
    // tracks compressedVectors.ramBytesUsed() without calling it for every inserted vector
    private CompressedPQVectorsBytesTracker compressedVectorsBytes;
    // With an ASH compressor, the vectors are only collected while rows arrive (in the temporary vector file, with
    // their ordinals here); flush() then encodes them all at once into ashVectors and builds the graph over those
    // codes in parallel, as JVector builds an ASH index. Until then builder is null. Without a model to inherit, ash
    // is null until flush trains one on a sample of the collected vectors.
    private final boolean ashEnabled;
    private AsymmetricHashing ash;
    private final BitSet ashOrdinals;
    // the number of ordinals in ashOrdinals, so size() costs nothing (it is called for every row)
    private int ashNodeCount;
    private final long ashBytesPerNode;
    // the part of ashBytesPerNode that is the node's code
    private final long ashCodeBytes;
    private ASHVectors ashVectors;
    // With NVQ and V5 postings, the ASH graph is built during the merge from codes, with no full-precision copy of the
    // vectors (see StreamingAsh); null otherwise, when the vectors are collected in the temporary file
    private final StreamingAsh streamingAsh;
    private GraphIndexBuilder builder;

    private final VectorFloat<?> globalMean;

    /**
     * @param memoryLimitBytes the memory limit of segment builders, which bounds the codes a streaming ASH graph
     *                         allocates ahead
     */
    public CompactionGraph(IndexComponents.ForWrite perIndexComponents, VectorCompressor<?> compressor, boolean unitVectors, long keyCount,
                           boolean allRowsHaveVectors, long memoryLimitBytes) throws IOException
    {
        this.perIndexComponents = perIndexComponents;
        this.context = perIndexComponents.context();
        this.version = perIndexComponents.version();
        this.unitVectors = unitVectors;
        // an ASH segment reports whether its own vectors are unit length, as a memtable flush does
        boolean ashCodes = compressor == null || compressor instanceof AsymmetricHashing;
        this.checkUnitLength = ashCodes && !context.getIndexWriterConfig().getSourceModel().hasKnownUnitLengthVectors();
        if (ashCodes)
            this.unitVectors = true;
        var indexConfig = context.getIndexWriterConfig();
        var termComparator = context.getValidator();
        dimension = ((VectorType<?>) termComparator).dimension;

        // We need to tell Chronicle Map (CM) how many entries to expect.  it's critical not to undercount,
        // or CM will crash.  However, we don't want to just pass in a max entries count of 2B, since it eagerly
        // allocated segments for that many entries, which takes about 25s.
        //
        // If our estimate turns out to be too small, it's not the end of the world, we'll flush this segment
        // and start another to avoid crashing CM.  But we'd rather not do this because the whole goal of
        // CompactionGraph is to write one segment only.
        var dd = perIndexComponents.descriptor();
        var rowsPerKey = max(1, Keyspace.open(dd.ksname).getColumnFamilyStore(dd.cfname).getMeanRowsPerPartition());
        long estimatedRows = (long) (1.1 * keyCount * rowsPerKey); // 10% fudge factor
        int maxRowsInGraph = Integer.MAX_VALUE - 100_000; // leave room for a few more async additions until we flush
        postingsEntriesAllocated = max(1000, (int) min(estimatedRows, maxRowsInGraph));

        serializer = (VectorType.VectorSerializer) termComparator.getSerializer();
        similarityFunction = indexConfig.getSimilarityFunction();
        postingsStructure = Structure.ONE_TO_ONE; // until proven otherwise
        this.compressor = compressor;
        // `allRowsHaveVectors` only tells us about data for which we have already built indexes; if we
        // are adding previously unindexed data then we could still encounter rows with null vectors,
        // so this is just a best guess.  If the guess is wrong then we end up with "holes" in the ordinal
        // sequence, which are renumbered away when the segment is written. JVector file formats before 4 cannot
        // store holes, so they always use synthetic ordinals.
        this.useSyntheticOrdinals = !V5OnDiskFormat.writeV5VectorPostings(version)
                                    || !V5VectorPostingsWriter.storesOrdinalGaps(version)
                                    || !allRowsHaveVectors;

        // the extension here is important to signal to CFS.scrubDataDirectories that it should be removed if present at restart
        postingsFile = perIndexComponents.tmpFileFor("postings_chonicle_map");
        postingsMap = ChronicleMapBuilder.of((Class<VectorFloat<?>>) (Class) VectorFloat.class, (Class<CompactionVectorPostings>) (Class) CompactionVectorPostings.class)
                                         .averageKeySize(dimension * Float.BYTES)
                                         .keySizeMarshaller(SizeMarshaller.constant((long) dimension * Float.BYTES))
                                         .averageValueSize(VectorPostings.emptyBytesUsed() + RamUsageEstimator.NUM_BYTES_OBJECT_REF + 2 * Integer.BYTES)
                                         .keyMarshaller(new VectorFloatMarshaller(dimension))
                                         .valueMarshaller(new VectorPostings.Marshaller())
                                         .entries(postingsEntriesAllocated)
                                         .createPersistedTo(postingsFile.toJavaIOFile());

        boolean ashCompressor = compressor instanceof AsymmetricHashing || (compressor == null && CassandraOnHeapGraph.writesAshCodes(context, version));
        boolean streaming = ashCompressor && JVectorVersionUtil.shouldWriteNVQ(dimension, version)
                            && V5OnDiskFormat.writeV5VectorPostings(version);
        // Formatted so that the full resolution vector is written at the ordinal * vector dimension offset; a
        // streaming ASH graph needs no such copy
        vectorsByOrdinalTmpFile = perIndexComponents.tmpFileFor("vectors_by_ordinal");
        onDiskVectorValuesWriter = streaming ? null : new OnDiskVectorValuesWriter(vectorsByOrdinalTmpFile, dimension);

        int jvectorVersion = version.onDiskFormat().jvectorFileFormatVersion();
        if (indexConfig.isHierarchyEnabled() && jvectorVersion < 4)
            logger.warn("Hierarchical graphs configured but node configured with V3OnDiskFormat.JVECTOR_VERSION {}. " +
                        "Skipping setting for {}", jvectorVersion, indexConfig.getIndexName());

        if (compressor instanceof ProductQuantization)
        {
            ashEnabled = false;
            streamingAsh = null;
            ash = null;
            ashOrdinals = null;
            ashBytesPerNode = 0;
            ashCodeBytes = 0;
            compressedVectors = new MutablePQVectors((ProductQuantization) compressor);
            compressedVectorsBytes = new CompressedPQVectorsBytesTracker(compressedVectors);
            builder = newGraphBuilder(BuildScoreProvider.pqBuildScoreProvider(similarityFunction, compressedVectors));
        }
        else if (ashCompressor)
        {
            // An inherited model is kept, not refined; see ashVectors
            ashEnabled = true;
            ash = (AsymmetricHashing) compressor;
            ashOrdinals = new BitSet();
            // a node's code, plus its base-layer neighbors (ids and scores, with overflow), which the graph
            // allocates at flush
            ashCodeBytes = (CassandraOnHeapGraph.ashEncodedBits(indexConfig, dimension) + Byte.SIZE - 1) / Byte.SIZE;
            ashBytesPerNode = ashCodeBytes
                              + (long) (indexConfig.getAnnMaxDegree(true) * indexConfig.getNeighborhoodOverflow(1.2f)) * (Integer.BYTES + Float.BYTES);
            streamingAsh = streaming ? new StreamingAsh(memoryLimitBytes) : null;
        }
        else
        {
            throw new IllegalArgumentException("Unsupported compressor: " + compressor);
        }

        globalMean = JVectorVersionUtil.shouldWriteNVQ(dimension, version) && streamingAsh == null
                     ? vts.createFloatVector(new float[dimension])
                     : null;
    }

    private GraphIndexBuilder newGraphBuilder(BuildScoreProvider bsp)
    {
        var indexConfig = context.getIndexWriterConfig();
        JVectorVersionUtil.applyGraphBuilderSettings();
        return new GraphIndexBuilder(bsp,
                                     dimension,
                                     indexConfig.getAnnMaxDegree(ashEnabled),
                                     indexConfig.getConstructionBeamWidth(),
                                     indexConfig.getNeighborhoodOverflow(1.2f),
                                     indexConfig.getAlpha(dimension > 3 ? 1.2f : 1.4f),
                                     indexConfig.isHierarchyEnabled() && version.onDiskFormat().jvectorFileFormatVersion() >= 4,
                                     true, // We always refine during compaction
                                     compactionSimdPool,
                                     compactionFjp);
    }

    /**
     * Trains an ASH model on {@code vectors}: ITQ, or a random projection when they are no more than the projected
     * dimensions, as JVector's streaming index trains at flush.
     */
    static AsymmetricHashing trainAsh(RandomAccessVectorValues vectors, IndexContext context, VectorSimilarityFunction similarityFunction) throws IOException
    {
        var config = context.getIndexWriterConfig();
        int encodedBits = CassandraOnHeapGraph.ashEncodedBits(config, vectors.dimension());
        int projected = config.getQuantizedDims(vectors.dimension());
        int optimizer = vectors.size() <= projected ? AsymmetricHashing.RANDOM : AsymmetricHashing.ITQ;
        return AsymmetricHashing.initialize(vectors, similarityFunction, optimizer, encodedBits, 1,
                                            config.getBitsPerDim(), compactionSimdPool);
    }

    /** Encodes {@code vectors} into ASH codes with {@code ash}, in parallel on the compaction SIMD pool. */
    static ASHVectors encodeAsh(AsymmetricHashing ash, RandomAccessVectorValues vectors)
    {
        return ash.encodeAll(vectors, compactionSimdPool);
    }

    /**
     * Encodes every collected vector into ASH codes at once, then inserts every node in parallel, each scored by
     * its code against the others' codes, as JVector builds an ASH index.
     */
    private void buildAshGraph() throws IOException
    {
        try (var vectorValues = new OnDiskVectorValues(vectorsByOrdinalTmpFile, dimension))
        {
            int[] nodes = ashOrdinals.stream().toArray();
            long start = nanoTime();
            if (ash == null)
            {
                // with no model to inherit, train one on the vectors, as JVector does before a build
                ash = trainAsh(new RemappedRandomAccessVectorValues(vectorValues, nodes), context, similarityFunction);
                compressor = ash;
                logger.info("Training the ASH model on a sample of {} vectors took {}ms", nodes.length, (nanoTime() - start) / 1_000_000);
                start = nanoTime();
            }
            // the temporary file holds zeros at ordinal holes, which get the missing vector's code
            ashVectors = ash.encodeAll(new CollectedVectorValues(vectorValues), compactionSimdPool);
            long encoded = nanoTime();
            var bsp = BuildScoreProvider.ashBuildScoreProvider(ashVectors);
            builder = newGraphBuilder(bsp);
            compactionFjp.submit(() -> Arrays.stream(nodes)
                                             .parallel()
                                             .forEach(ordinal -> builder.addGraphNode(ordinal, bsp.searchProviderFor(ordinal))))
                         .join();
            logger.info("Encoding {} ASH codes took {}ms; inserting {} nodes took {}ms", ashVectors.count(),
                        (encoded - start) / 1_000_000, nodes.length, (nanoTime() - encoded) / 1_000_000);
        }
    }

    // The parallel writer settings for graphs built from sstables: the cassandra.sai.vector.compaction.* property if set,
    // else the deprecated name it replaces.

    @VisibleForTesting
    static boolean parallelEncodingWritingEnabled()
    {
        return CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_ENABLED
               .getBoolean(CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_ENABLED.getBoolean());
    }

    @VisibleForTesting
    static int parallelEncodingWritingNumThreads()
    {
        return CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_NUM_THREADS
               .getInt(CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_NUM_THREADS.getInt());
    }

    @VisibleForTesting
    static boolean parallelEncodingWritingDirectBuffers()
    {
        return CassandraRelevantProperties.SAI_VECTOR_COMPACTION_ENCODE_AND_WRITE_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS
               .getBoolean(CassandraRelevantProperties.SAI_ENCODE_AND_WRITE_VECTOR_GRAPH_IN_PARALLEL_USE_DIRECT_BUFFERS.getBoolean());
    }

    /** The collected vectors by ordinal, null at ordinals never collected. */
    private final class CollectedVectorValues implements RandomAccessVectorValues
    {
        private final RandomAccessVectorValues vectors;

        CollectedVectorValues(RandomAccessVectorValues vectors)
        {
            this.vectors = vectors;
        }

        @Override
        public int size()
        {
            return vectors.size();
        }

        @Override
        public int dimension()
        {
            return vectors.dimension();
        }

        @Override
        public VectorFloat<?> getVector(int ordinal)
        {
            return ashOrdinals.get(ordinal) ? vectors.getVector(ordinal) : null;
        }

        @Override
        public boolean isValueShared()
        {
            return vectors.isValueShared();
        }

        @Override
        public RandomAccessVectorValues copy()
        {
            return new CollectedVectorValues(vectors.copy());
        }
    }

    private RandomAccessOnDiskGraphIndexWriter createTermsWriter(File termsFile, long termsOffset, OrdinalMapper ordinalMapper, NVQuantization nvq) throws IOException
    {
        // We call termsFile.toJavaIOFile().toPath() to get a local file.
        var path = termsFile.toJavaIOFile().toPath();
        var graph = builder.getGraph();

        var writerBuilder = PARALLEL_ENCODING_WRITING
                            ? new OnDiskParallelGraphIndexWriter.Builder(graph, path)
                              .withStartOffset(termsOffset)
                              .withParallelWorkerThreads(PARALLEL_ENCODING_WRITING_NUM_THREADS)
                              .withParallelDirectBuffers(PARALLEL_ENCODING_WRITING_USE_DIRECT_BUFFERS)
                            : new OnDiskGraphIndexWriter.Builder(graph, path).withStartOffset(termsOffset);

        writerBuilder.with(nvq != null ? new NVQ(nvq) : new InlineVectors(dimension))
                     .withVersion(version.onDiskFormat().jvectorFileFormatVersion())
                     .withMapper(ordinalMapper);
        if (version.onDiskFormat().jvectorFileFormatVersion() >= 7)
            writerBuilder.withPageAlignment(CassandraOnHeapGraph.GRAPH_PAGE_BYTES);
        if (compressor instanceof ProductQuantization && JVectorVersionUtil.shouldWriteFused(version))
            writerBuilder.with(new FusedPQ(graph.getDegree(0), (ProductQuantization) compressor));
        else if (compressor instanceof AsymmetricHashing && JVectorVersionUtil.shouldWriteFused(version))
            writerBuilder.with(new FusedASH(graph.getDegree(0), (AsymmetricHashing) compressor));
        var writer = writerBuilder.build();
        CassandraOnHeapGraph.recordGraphWriter(writer, PARALLEL_ENCODING_WRITING_NUM_THREADS, PARALLEL_ENCODING_WRITING_USE_DIRECT_BUFFERS);
        return writer;
    }

    @Override
    public void close() throws IOException
    {
        // this gets called in `finally` blocks, so use closeQuietly to avoid generating additional exceptions
        FileUtils.closeQuietly(postingsMap);
        FileUtils.closeQuietly(onDiskVectorValuesWriter);
        FileUtils.closeQuietly(streamingAsh);
        Files.delete(postingsFile.toJavaIOFile().toPath());
        Files.deleteIfExists(vectorsByOrdinalTmpFile.toJavaIOFile().toPath());
    }

    public int size()
    {
        // a streaming ASH graph lags the collected vectors until flush
        return builder == null || (streamingAsh != null && ashVectors == null) ? ashNodeCount : builder.getGraph().size();
    }

    public boolean isEmpty()
    {
        return rowsAdded == 0;
    }

    /**
     * @return the result of adding the given (vector) term; see {@link InsertionResult}
     */
    public InsertionResult maybeAddVector(ByteBuffer term, int segmentRowId) throws IOException
    {
        assert term != null && term.remaining() != 0;

        var vector = vts.createFloatVector(serializer.deserializeFloatArray(term));
        // Validate the vector.  Since we are compacting, invalid vectors are ignored instead of failing the operation.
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
            return new InsertionResult(0);
        }

        // if we don't see sequential rowids, it means the skipped row(s) have null vectors
        if (segmentRowId != lastRowId + 1)
            postingsStructure = Structure.ZERO_OR_ONE_TO_MANY;
        lastRowId = segmentRowId;
        rowsAdded++;

        var bytesUsed = 0L;
        // QueryContext allows us to avoid re-serializing the vector. Closing the queryContext releases the lock.
        // Note that a normal put operation follows this flow, so the overhead of acquiring the lock is required.
        try (var postingsQueryContext = postingsMap.queryContext(vector))
        {
            // Closing the query context releases the lock.
            //noinspection LockAcquiredButNotSafelyReleased
            postingsQueryContext.writeLock().lock();
            var absentEntry = postingsQueryContext.absentEntry();
            if (absentEntry != null)
            {
                // add a new entry
                // this all runs on the same compaction thread, so we don't need to worry about concurrency
                int ordinal = useSyntheticOrdinals ? nextOrdinal++ : segmentRowId;
                assert ordinal > maxOrdinal : "Unexpected ordinal " + ordinal + " previous max " + maxOrdinal;
                maxOrdinal = ordinal;
                CompactionVectorPostings postings = new CompactionVectorPostings(ordinal, segmentRowId);
                Data<CompactionVectorPostings> data = postingsQueryContext.wrapValueAsData(postings);
                absentEntry.doInsert(data);

                // fine-tune the PQ if we've collected enough vectors
                if (compressor instanceof ProductQuantization && !pqFinetuned && postingsMap.size() >= PQ_TRAINING_SIZE)
                {
                    // walk the on-disk Postings once to build (1) a dense list of vectors with no missing entries or zeros
                    // and (2) a map of vectors keyed by ordinal
                    var trainingVectors = new ArrayList<VectorFloat<?>>(postingsMap.size());
                    var vectorsByOrdinal = new Int2ObjectHashMap<VectorFloat<?>>();
                    postingsMap.forEachEntry(entry -> {
                        // We copy here to be extra safe because at the time of writing, I couldn't find definitive
                        // proof that forEachEntry doesn't reuse the float[] backing the instance. Since this is only
                        // ever called for MAX_PQ_TRAINING_SET_SIZE vectors at a time, the cost is essentially fixed
                        // and is unlikely to contribute much to compaction duration.
                        var vectorClone = entry.key().get().copy();
                        trainingVectors.add(vectorClone);
                        vectorsByOrdinal.put(VectorPostings.Marshaller.extractOrdinal(entry), vectorClone);
                    });

                    // lock the addGraphNode threads out so they don't try to use old pq codepoints against the new codebook
                    trainingLock.writeLock().lock();
                    try
                    {
                        // Fine tune the pq codebook
                        compressor = ((ProductQuantization) compressor).refine(new ListRandomAccessVectorValues(trainingVectors, dimension));
                        trainingVectors.clear(); // don't need these anymore so let GC reclaim if it wants to

                        long originalBytesUsed = compressedVectors.ramBytesUsed();
                        // re-encode the vectors added so far
                        int encodedVectorCount = compressedVectors.count();
                        compressedVectors = new MutablePQVectors((ProductQuantization) compressor);
                        compactionFjp.submit(() -> {
                            IntStream.range(0, encodedVectorCount)
                                     .parallel()
                                     .forEach(i -> {
                                         var v = vectorsByOrdinal.get(i);
                                         if (v == null)
                                             compressedVectors.setZero(i);
                                         else
                                             compressedVectors.encodeAndSet(i, v);
                                     });
                        }).join();

                        // Update bytes to account for new encoding. This isn't expected to change, but just
                        // in case it does, we track it here.
                        compressedVectorsBytes = new CompressedPQVectorsBytesTracker(compressedVectors);
                        bytesUsed += (compressedVectorsBytes.bytesUsed() - originalBytesUsed);

                        // Keep the existing edges but recompute their scores
                        builder = GraphIndexBuilder.rescore(builder, BuildScoreProvider.pqBuildScoreProvider(similarityFunction, compressedVectors));
                    }
                    finally
                    {
                        trainingLock.writeLock().unlock();
                    }
                    pqFinetuned = true;
                }

                // Update the global mean, if we're tracking it (which is currently only done when we will write using NVQ)
                if (globalMean != null)
                    VectorUtil.addInPlace(globalMean, vector);

                // Store the vector on disk in a mapping from ordinal -> vector for fast retrieval later. This mapping
                // is only needed during index build. It is a temp file.
                if (onDiskVectorValuesWriter != null)
                    onDiskVectorValuesWriter.write(ordinal, vector);

                if (ashEnabled)
                {
                    // collected, and encoded and inserted at flush (see ashVectors), or as the merge goes by streamingAsh
                    ashOrdinals.set(ordinal);
                    ashNodeCount++;
                    long nodeBytes = streamingAsh != null ? streamingAsh.add(ordinal, vector) : ashBytesPerNode;
                    if (checkUnitLength && unitVectors && !(Math.abs(VectorUtil.dotProduct(vector, vector) - 1.0f) < 0.01))
                        unitVectors = false;
                    return new InsertionResult(bytesUsed + postings.ramBytesUsed() + nodeBytes);
                }

                // Fill in any holes in the pqVectors (setZero has the side effect of increasing the count)
                while (compressedVectors.count() < ordinal)
                    compressedVectors.setZero(compressedVectors.count());
                compressedVectors.encodeAndSet(ordinal, vector);

                // Track the bytes used as a result of this operation
                bytesUsed += postings.ramBytesUsed();
                bytesUsed += compressedVectorsBytes.refreshBytesUsedDelta();
                return new InsertionResult(bytesUsed, ordinal, vector);
            }

            // postings list already exists, just add the new key
            if (postingsStructure == Structure.ONE_TO_ONE)
                postingsStructure = Structure.ONE_TO_MANY;

            var postingsEntry = postingsQueryContext.entry();
            assert postingsEntry != null;
            var postings = postingsEntry.value().get();
            var newPosting = postings.add(segmentRowId);
            assert newPosting;
            bytesUsed += postings.bytesPerPosting();
            Data<CompactionVectorPostings> updatedPostings = postingsQueryContext.wrapValueAsData(postings);
            postingsEntry.doReplaceValue(updatedPostings); // re-serialize value to disk

            return new InsertionResult(bytesUsed);
        }
    }

    public long addGraphNode(InsertionResult result)
    {
        assert !ashEnabled : "ASH nodes are inserted at flush";
        trainingLock.readLock().lock();
        try
        {
            return builder.addGraphNode(result.ordinal, result.vector);
        }
        finally
        {
            trainingLock.readLock().unlock();
        }
    }

    public SegmentMetadata.ComponentMetadataMap flush() throws IOException
    {
        // Close the temporary file so the reader will know it is the end of the file.
        if (onDiskVectorValuesWriter != null)
            onDiskVectorValuesWriter.close();
        if (streamingAsh != null)
            streamingAsh.finish();
        else if (ashEnabled)
            buildAshGraph();

        int nInProgress = builder.insertsInProgress();
        assert nInProgress == 0 : String.format("Attempting to write graph while %d inserts are in progress", nInProgress);
        assert !useSyntheticOrdinals || nextOrdinal == builder.getGraph().size() : String.format("nextOrdinal %d != graph size %d -- ordinals should be sequential",
                                                                                                 nextOrdinal, builder.getGraph().size());
        assert codes().count() == builder.getGraph().getIdUpperBound() : String.format("Largest vector id %d != largest graph id %d",
                                                                                       codes().count(), builder.getGraph().getIdUpperBound());
        assert postingsMap.keySet().size() == builder.getGraph().size() : String.format("postings map entry count %d != vector count %d",
                                                                                        postingsMap.keySet().size(), builder.getGraph().size());
        if (logger.isDebugEnabled())
        {
            logger.debug("Writing graph with {} rows and {} distinct vectors", rowsAdded, builder.getGraph().size());
            logger.debug("Estimated size is {} + {}", codes().ramBytesUsed(), builder.getGraph().ramBytesUsed());
        }

        var codesComponent = ashEnabled ? IndexComponentType.ASH : IndexComponentType.PQ;
        try (var postingsOutput = perIndexComponents.addOrGet(IndexComponentType.POSTING_LISTS).openOutput(true);
             var codesOutput = perIndexComponents.addOrGet(codesComponent).openOutput(true))
        {
            SAICodecUtils.writeHeader(postingsOutput);
            SAICodecUtils.writeHeader(codesOutput);

            // write postings asynchronously while we run cleanup()
            var ordinalMapper = new AtomicReference<OrdinalMapper>();
            long postingsOffset = postingsOutput.getFilePointer();
            var es = ExecutorFactory.Global.executorFactory().sequential("CompactionGraphPostingsWriter");
            var postingsFuture = es.submit(() -> {
                // V2 doesn't support ONE_TO_MANY so force it to ZERO_OR_ONE_TO_MANY if necessary;
                // similarly, if we've been using synthetic ordinals then we can't map to ONE_TO_MANY
                // (ending up at ONE_TO_MANY when the source sstables were not is unusual, but possible,
                // if a row with null vector in sstable A gets updated with a vector in sstable B)
                // If there are too many holes, we leave the mapping on the disk.
                if (postingsStructure == Structure.ONE_TO_MANY
                    && (!V5OnDiskFormat.writeV5VectorPostings(version)
                        || useSyntheticOrdinals
                        || V5VectorPostingsWriter.tooManyOrdinalMappingHoles(postingsMap.size(), rowsAdded)))
                {
                    postingsStructure = Structure.ZERO_OR_ONE_TO_MANY;
                }
                var rp = V5VectorPostingsWriter.describeForCompaction(postingsStructure,
                                                                      builder.getGraph().size(),
                                                                      lastRowId,
                                                                      maxOrdinal,
                                                                      postingsMap,
                                                                      version);
                ordinalMapper.set(rp.ordinalMapper);
                if (streamingAsh != null)
                {
                    new V5VectorPostingsWriter<Integer>(rp).writePostings(postingsOutput.asSequentialWriter(), postingsByOrdinal(rp));
                    return rp;
                }
                try (var vectorValues = new OnDiskVectorValues(vectorsByOrdinalTmpFile, dimension))
                {
                    writePostings(version, rp, postingsOutput, vectorValues);
                    return rp;
                }
            });

            // complete internal graph clean up
            builder.cleanup();

            // wait for postings to finish writing and clean up related resources
            V5VectorPostingsWriter.RemappedPostings rp = postingsFuture.get();
            long postingsLength = postingsOutput.getFilePointer() - postingsOffset;
            es.shutdown();

            // The codes must be written after postings (non-fused path) so we have the ordinal mapping needed to densify the codes.
            long codesOffset = codesOutput.getFilePointer();
            boolean writeFusedPQ = JVectorVersionUtil.shouldWriteFused(version);
            var compressionType = ashEnabled ? VectorCompression.CompressionType.ASH : VectorCompression.CompressionType.PRODUCT_QUANTIZATION;
            CassandraOnHeapGraph.writePqHeader(codesOutput.asSequentialWriter(), unitVectors, compressionType, version);
            if (ashEnabled && writeFusedPQ)
            {
                // with FusedASH, as with FusedPQ, the graph holds the codes and the ASH file only the model
                ash.write(codesOutput.asSequentialWriter(), version.onDiskFormat().jvectorFileFormatVersion());
            }
            else if (writeFusedPQ)
            {
                // With FusedPQ the per-vector codes are embedded in TERMS_DATA; only the codebook
                // (compressor metadata) is needed in the PQ file so that the query vector can be
                // encoded at search time. Writing full PQVectors here would duplicate the codes on disk.
                compressor.write(codesOutput.asSequentialWriter(), version.onDiskFormat().jvectorFileFormatVersion());
            }
            else if (rp.ordinalMapper instanceof V5VectorPostingsWriter.RenumberingMapper)
            {
                int[] newToOld = ((V5VectorPostingsWriter.RenumberingMapper) rp.ordinalMapper).newToOld();
                if (ashEnabled)
                    ashVectors.write(codesOutput.asSequentialWriter(), version.onDiskFormat().jvectorFileFormatVersion(), newToOld);
                else
                    compressedVectors.write(codesOutput.asSequentialWriter(), version.onDiskFormat().jvectorFileFormatVersion(), newToOld);
            }
            else if (ashEnabled)
            {
                ashVectors.write(codesOutput.asSequentialWriter(), version.onDiskFormat().jvectorFileFormatVersion());
            }
            else
            {
                compressedVectors.write(codesOutput.asSequentialWriter(), version.onDiskFormat().jvectorFileFormatVersion());
            }
            long codesLength = codesOutput.getFilePointer() - codesOffset;

            // write the graph edge lists and optionally fused adc features
            var start = nanoTime();

            // Null if we not using nvq
            NVQuantization nvq = streamingAsh != null ? streamingAsh.nvq : createNVQ();
            // registered only now, so that an index whose vectors are all invalid has no graph component
            File termsFile = perIndexComponents.addOrGet(IndexComponentType.TERMS_DATA).file();
            long termsOffset = (termsFile.exists() ? termsFile.length() : 0) + SAICodecUtils.headerSize();
            long termsLength;
            try(var writer = createTermsWriter(termsFile, termsOffset, ordinalMapper.get(), nvq))
            {
                writer.getOutput().seek(termsFile.length()); // position at the end of the previous segment before writing our own header
                SAICodecUtils.writeHeader(SAICodecUtils.toLuceneOutput(writer.getOutput()), version);
                // OnDiskVectorValues is thread safe, making it safe to close over it. A streaming ASH graph reads the NVQ
                // codes it encoded during the merge instead.
                try (var vectorValues = streamingAsh != null ? null : new OnDiskVectorValues(vectorsByOrdinalTmpFile, dimension))
                {
                    EnumMap<FeatureId, IntFunction<Feature.State>> supplier;
                    if (streamingAsh != null)
                    {
                        supplier = Feature.singleStateFactory(FeatureId.NVQ_VECTORS, streamingAsh::nvqState);
                    }
                    else if (nvq != null)
                    {
                        supplier = Feature.singleStateFactory(FeatureId.NVQ_VECTORS, ordinal -> {
                            return new NVQ.State(nvq.encode(vectorValues.getVector(ordinal)));
                        });
                    }
                    else
                    {
                        supplier = Feature.singleStateFactory(FeatureId.INLINE_VECTORS, ordinal -> {
                            return new InlineVectors.State(vectorValues.getVector(ordinal));
                        });
                    }
                    if (writer.getFeatureSet().contains(FeatureId.FUSED_PQ))
                    {
                        try (var view = builder.getGraph().getView())
                        {
                            supplier.put(FeatureId.FUSED_PQ, ordinal -> new FusedPQ.State(view, compressedVectors, ordinal));
                            writer.write(supplier);
                        }
                    }
                    else if (writer.getFeatureSet().contains(FeatureId.FUSED_ASH))
                    {
                        try (var view = builder.getGraph().getView())
                        {
                            supplier.put(FeatureId.FUSED_ASH, ordinal -> new FusedASH.State(view, ashVectors, ordinal));
                            writer.write(supplier);
                        }
                    }
                    else
                    {
                        writer.write(supplier);
                    }
                }
                catch (Exception e)
                {
                    // Closing threadLocalReaders can throw Exception, but we don't expect it to.
                    throw new RuntimeException(e);
                }

                SAICodecUtils.writeFooter(writer.getOutput(), writer.checksum());
                logger.info("Writing graph took {}ms", (nanoTime() - start) / 1_000_000);
                termsLength = writer.getOutput().position() - termsOffset;
            }
            // write remaining footers/checksums
            SAICodecUtils.writeFooter(codesOutput);
            SAICodecUtils.writeFooter(postingsOutput);

            // add components to the metadata map
            return CassandraOnHeapGraph.createMetadataMap(termsOffset, termsLength, postingsOffset, postingsLength, codesComponent, codesOffset, codesLength);
        }
        catch (ExecutionException | InterruptedException e)
        {
            throw new RuntimeException(e);
        }
    }

    private NVQuantization createNVQ()
    {
        // If we don't have a global mean, we are not using NVQ
        if (globalMean == null)
            return null;
        // Scale in place then create the NVQ
        VectorUtil.scale(globalMean, 1.0f / codes().count());
        return NVQuantization.create(globalMean, JVectorVersionUtil.NUM_SUB_VECTORS);
    }

    private long writePostings(Version version, V5VectorPostingsWriter.RemappedPostings rp, IndexOutputWriter postingsOutput,
                              RandomAccessVectorValues vectorValues) throws IOException
    {
        if (V5OnDiskFormat.writeV5VectorPostings(version))
        {
            return new V5VectorPostingsWriter<Integer>(rp).writePostings(postingsOutput.asSequentialWriter(), vectorValues, postingsMap);
        }
        else
        {
            assert postingsStructure == Structure.ONE_TO_ONE || postingsStructure == Structure.ZERO_OR_ONE_TO_MANY;
            return new V2VectorPostingsWriter<Integer>(postingsStructure == Structure.ONE_TO_ONE, builder.getGraph().size(), rp.ordinalMapper::newToOld)
                   .writePostings(postingsOutput.asSequentialWriter(), vectorValues, postingsMap, Set.of());
        }
    }

    public long ramBytesUsed()
    {
        if (builder == null)
            return streamingAsh == null ? ashBytesPerNode * ashNodeCount : streamingAsh.ramBytesUsed(ashNodeCount);
        return codes().ramBytesUsed() + builder.getGraph().ramBytesUsed();
    }

    /** The codes the graph is built with: ASH codes with an ASH compressor, PQ codes otherwise. */
    private CompressedVectors codes()
    {
        if (ashVectors != null)
            return ashVectors;
        return streamingAsh != null ? streamingAsh.codes.live() : compressedVectors;
    }

    public boolean requiresFlush()
    {
        // a streaming ASH graph also flushes before its ordinals outgrow its code store
        return size() >= postingsEntriesAllocated
               || (streamingAsh != null && maxOrdinal + 1 >= streamingAsh.capacity);
    }

    /**
     * Whether a vector at {@code segmentRowId} could get an ordinal past a streaming ASH graph's code store, whose
     * ordinals are row ids unless they are synthetic.
     */
    public boolean exceedsCodeStore(long segmentRowId)
    {
        return streamingAsh != null && !useSyntheticOrdinals && segmentRowId >= streamingAsh.capacity;
    }

    /**
     * Each node's postings by its ordinal, for the rows of a streaming ASH graph, which keeps no copy of the vectors
     * the postings are keyed by. Read from the postings map only when the rows need a generic mapping.
     */
    private IntFunction<CompactionVectorPostings> postingsByOrdinal(V5VectorPostingsWriter.RemappedPostings rp)
    {
        if (rp.structure != Structure.ZERO_OR_ONE_TO_MANY)
            return ordinal -> { throw new IllegalStateException("Postings by ordinal are only read for a generic mapping"); };
        var byOrdinal = new Int2ObjectHashMap<CompactionVectorPostings>();
        postingsMap.forEachEntry(entry -> {
            var postings = entry.value().get();
            byOrdinal.put(postings.getOrdinal(), postings);
        });
        return byOrdinal::get;
    }

    /**
     * Builds an ASH graph from codes while the merge produces rows, as JVector builds one, with no full-precision copy
     * of the vectors on disk. The first vectors (a random sample, since rows arrive in token order) are held until
     * the model is fixed: the inherited one, or one trained on them. They also give NVQ its mean. From then on every
     * batch of new vectors is encoded into ASH codes (an immutable store, filled in place) and NVQ codes (a temporary
     * file, a quarter of the vectors' size) and inserted into the graph, on the compaction pool; a bounded number of
     * batches in flight bounds the vectors held. Flush waits for the last batches and writes the codes it kept.
     */
    private final class StreamingAsh implements Closeable
    {
        private static final int BATCH = 256;
        private final int capacity;
        private final int sampleSize;
        private final List<VectorFloat<?>> sample = new ArrayList<>();
        private final List<Integer> sampleOrdinals = new ArrayList<>();
        private VectorFloat<?>[] batchVectors = new VectorFloat<?>[BATCH];
        private int[] batchOrdinals = new int[BATCH];
        private int batchCount;
        private final long vectorBytes = (long) dimension * Float.BYTES;
        // a slot of the code store: its sign words or body, scale, offset, landmark and symmetric offset
        private final long slotBytes;
        // a node's other memory: its base-layer neighbors
        private final long edgeBytes = ashBytesPerNode - ashCodeBytes;
        // the code slots charged while sampling: those up to the highest sampled ordinal, which a store fixed then holds
        private long spanBytes;
        private final int maxInFlight;
        private final Semaphore inFlight;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final File nvqFile;
        private FileChannel nvqChannel;
        private int nvqBytes;
        private NVQuantization nvq;
        private ASHVectors.Builder codes;
        private BuildScoreProvider scores;
        private long startNanos;

        StreamingAsh(long memoryLimitBytes) throws IOException
        {
            // the batches in flight hold their vectors: 4 per compaction thread, within an eighth of the memory limit
            long batchBytes = BATCH * vectorBytes;
            this.maxInFlight = (int) max(1, min(4L * compactionFjp.getParallelism(), memoryLimitBytes / 8 / batchBytes));
            this.inFlight = newSemaphore(maxInFlight);
            var config = context.getIndexWriterConfig();
            int projected = config.getQuantizedDims(dimension);
            int bits = config.getBitsPerDim();
            this.slotBytes = (long) Long.BYTES * AsymmetricHashing.QuantizedVector.signWordsForDims(projected, bits)
                             + AsymmetricHashing.QuantizedVector.bodyBytesForDims(projected, bits) + 3L * Float.BYTES + Byte.BYTES;
            // the model: the inherited one, or about what a trained one holds, two double and one float projections
            long modelBytes = ash != null ? ash.ramBytesUsed() : (long) projected * dimension * (2 * Double.BYTES + Float.BYTES);
            // the code store is allocated whole, so it holds no more nodes than the rest of the memory limit allows
            this.capacity = (int) min(postingsEntriesAllocated,
                                      max(1000, (memoryLimitBytes - maxInFlight * batchBytes - modelBytes) / (slotBytes + edgeBytes)));
            // the sample ASH training draws, 20 vectors per dimension; with an inherited model, only the NVQ mean
            this.sampleSize = ash == null ? 20 * dimension : dimension;
            this.nvqFile = perIndexComponents.tmpFileFor("nvq_by_ordinal");
        }

        /**
         * Takes the vector of a new ordinal, which this keeps until it is encoded, and returns the memory the node
         * adds: until the model is fixed, its vector and the code slots up to its ordinal; then, once, the code store
         * and the vectors of the batches in flight, less what the sample was charged, which is freed; and the graph's
         * per-node memory.
         */
        long add(int ordinal, VectorFloat<?> vector) throws IOException
        {
            checkFailure();
            if (ordinal >= capacity)
                throw new IllegalStateException("Ordinal " + ordinal + " exceeds the ASH code store's " + capacity);
            if (codes == null)
            {
                sample.add(vector);
                sampleOrdinals.add(ordinal);
                long span = (ordinal + 1L) * slotBytes;
                long bytes = edgeBytes + vectorBytes + span - spanBytes;
                spanBytes = span;
                if (sample.size() >= sampleSize)
                {
                    int sampled = sample.size();
                    start(capacity);
                    bytes += codes.live().ramBytesUsed() - spanBytes - sampled * vectorBytes + maxInFlight * BATCH * vectorBytes;
                }
                return bytes;
            }
            batchVectors[batchCount] = vector;
            batchOrdinals[batchCount] = ordinal;
            if (++batchCount == BATCH)
                submitBatch();
            return edgeBytes;
        }

        /** The memory of the vectors held, and the code slots charged, until the model is fixed. */
        long sampleBytes()
        {
            return codes == null ? sample.size() * vectorBytes + spanBytes : 0;
        }

        /** The memory charged to the limiter for {@code nodes} nodes. */
        long ramBytesUsed(int nodes)
        {
            long bytes = edgeBytes * nodes;
            return codes == null ? bytes + sampleBytes() : bytes + codes.live().ramBytesUsed() + maxInFlight * BATCH * vectorBytes;
        }

        /** Fixes the model and the NVQ mean from the sample, then encodes and inserts the sample. */
        private void start(int storeCapacity) throws IOException
        {
            startNanos = nanoTime();
            if (ash == null)
            {
                // with no model to inherit, train one on the sample, as JVector does before a build
                ash = trainAsh(new ListRandomAccessVectorValues(sample, dimension), context, similarityFunction);
                compressor = ash;
                logger.info("Training the ASH model on the first {} vectors took {}ms", sample.size(), (nanoTime() - startNanos) / 1_000_000);
            }
            var mean = vts.createFloatVector(new float[dimension]);
            for (var v : sample)
                VectorUtil.addInPlace(mean, v);
            VectorUtil.scale(mean, 1.0f / sample.size());
            nvq = NVQuantization.create(mean, JVectorVersionUtil.NUM_SUB_VECTORS);
            nvqBytes = nvq.compressedVectorSize();
            nvqChannel = FileChannel.open(nvqFile.toJavaIOFile().toPath(), StandardOpenOption.CREATE, StandardOpenOption.READ,
                                          StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING);
            codes = ash.vectorsBuilder(storeCapacity);
            scores = BuildScoreProvider.ashBuildScoreProvider(codes.live());
            builder = newGraphBuilder(scores);
            for (int i = 0; i < sample.size(); i++)
            {
                batchVectors[batchCount] = sample.get(i);
                batchOrdinals[batchCount] = sampleOrdinals.get(i);
                if (++batchCount == BATCH)
                    submitBatch();
            }
            sample.clear();
            sampleOrdinals.clear();
        }

        /** Takes permits from {@code inFlight}, waiting through interrupts and restoring the interrupt status after. */
        private void acquireUninterruptibly(int permits)
        {
            boolean interrupted = false;
            while (true)
            {
                try
                {
                    inFlight.acquire(permits);
                    break;
                }
                catch (InterruptedException e)
                {
                    interrupted = true;
                }
            }
            if (interrupted)
                Thread.currentThread().interrupt();
        }

        private void submitBatch()
        {
            var vectors = batchVectors;
            var ordinals = batchOrdinals;
            int count = batchCount;
            batchVectors = new VectorFloat<?>[BATCH];
            batchOrdinals = new int[BATCH];
            batchCount = 0;
            acquireUninterruptibly(1);
            try
            {
                compactionFjp.execute(() -> {
                    try
                    {
                        encodeAndInsert(vectors, ordinals, count);
                    }
                    catch (Throwable t)
                    {
                        failure.compareAndSet(null, t);
                    }
                    finally
                    {
                        inFlight.release(1);
                    }
                });
            }
            catch (Throwable t)
            {
                inFlight.release(1);
                throw t;
            }
        }

        private void encodeAndInsert(VectorFloat<?>[] vectors, int[] ordinals, int count) throws IOException
        {
            codes.encode(vectors, ordinals, count);
            var buffer = ByteBuffer.allocate(nvqBytes);
            for (int i = 0; i < count; i++)
            {
                buffer.clear();
                nvq.encode(vectors[i]).write(new ByteBufferIndexWriter(buffer, false));
                buffer.flip();
                long position = (long) ordinals[i] * nvqBytes;
                while (buffer.hasRemaining())
                    position += nvqChannel.write(buffer, position);
            }
            // a node is inserted once its code, and every earlier batch's, can be scored
            for (int i = 0; i < count; i++)
                builder.addGraphNode(ordinals[i], scores.searchProviderFor(ordinals[i]));
        }

        /** Encodes and inserts what is left, waits for every batch, and keeps the codes. */
        void finish() throws IOException
        {
            // a segment that ends before the model is fixed is given codes for its ordinals only, as charged in add
            if (codes == null)
                start(maxOrdinal + 1);
            if (batchCount > 0)
                submitBatch();
            long waitStart = nanoTime();
            acquireUninterruptibly(maxInFlight);
            inFlight.release(maxInFlight);
            checkFailure();
            ashVectors = codes.build(maxOrdinal + 1);
            logger.info("Encoded and inserted {} ASH nodes while merging in {}ms ({}ms after the merge)", ashNodeCount,
                        (nanoTime() - startNanos) / 1_000_000, (nanoTime() - waitStart) / 1_000_000);
        }

        /** The NVQ code encoded for {@code ordinal}. */
        NVQ.State nvqState(int ordinal)
        {
            try
            {
                var buffer = ByteBuffer.allocate(nvqBytes);
                long position = (long) ordinal * nvqBytes;
                while (buffer.hasRemaining())
                {
                    int read = nvqChannel.read(buffer, position);
                    if (read < 0)
                        throw new IOException("No NVQ code for ordinal " + ordinal);
                    position += read;
                }
                buffer.flip();
                return new NVQ.State(NVQuantization.QuantizedVector.load(new ByteBufferReader(buffer)));
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private void checkFailure()
        {
            var t = failure.get();
            if (t != null)
                throw new RuntimeException("Error encoding or inserting ASH nodes", t);
        }

        @Override
        public void close() throws IOException
        {
            // let batches still running finish before their file goes
            acquireUninterruptibly(maxInFlight);
            inFlight.release(maxInFlight);
            FileUtils.closeQuietly(nvqChannel);
            Files.deleteIfExists(nvqFile.toJavaIOFile().toPath());
        }
    }

    public static class VectorFloatMarshaller implements BytesReader<VectorFloat<?>>, BytesWriter<VectorFloat<?>> {

        private final int dimension;

        public VectorFloatMarshaller(int dimension)
        {
            this.dimension = dimension;
        }

        @Override
        public void write(Bytes out, VectorFloat<?> vector) {
            for (int i = 0; i < vector.length(); i++) {
                out.writeFloat(vector.get(i));
            }
        }

        @Override
        public VectorFloat<?> read(Bytes in, VectorFloat<?> using) {
            if (using == null) {
                float[] data = new float[dimension];
                for (int i = 0; i < dimension; i++) {
                    data[i] = in.readFloat();
                }
                return vts.createFloatVector(data);
            }

            for (int i = 0; i < dimension; i++) {
                using.set(i, in.readFloat());
            }
            return using;
        }
    }

    /**
     * AddResult is a container for the result of maybeAddVector.  If this call resulted in a new
     * vector being added to the graph, then `ordinal` and `vector` fields will be populated, otherwise
     * they will be null.
     * <p>
     * bytesUsed is always populated and non-negative (it will be smaller, but not zero,
     * when adding a vector that already exists in the graph to a new row), except when a streaming ASH graph frees
     * the sample it held.
     */
    public static class InsertionResult
    {
        public final long bytesUsed;
        public final Integer ordinal;
        public final VectorFloat<?> vector;

        public InsertionResult(long bytesUsed, Integer ordinal, VectorFloat<?> vector)
        {
            this.bytesUsed = bytesUsed;
            this.ordinal = ordinal;
            this.vector = vector;
        }

        public InsertionResult(long bytesUsed)
        {
            this(bytesUsed, null, null);
        }
    }

}
