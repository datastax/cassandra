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

import java.io.IOException;
import java.util.Arrays;
import java.util.Set;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedASH;
import io.github.jbellis.jvector.graph.disk.feature.NVQ;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.SearchScoreProvider;
import io.github.jbellis.jvector.quantization.ASHVectors;
import io.github.jbellis.jvector.quantization.AsymmetricHashing;
import io.github.jbellis.jvector.quantization.CompressedVectors;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.util.ExplicitThreadLocal;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v3.V3OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter.Structure;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph.PQVersion;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.index.sai.utils.RowIdWithScore;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.lucene.index.CorruptIndexException;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;


public class CassandraDiskAnn
{
    private static final Logger logger = LoggerFactory.getLogger(CassandraDiskAnn.class.getName());

    public static final int PQ_MAGIC = 0xB011A61C; // PQ_MAGIC, with a lot of liberties taken
    protected final PerIndexFiles indexFiles;
    private final ColumnQueryMetrics.VectorIndexMetrics columnQueryMetrics;
    protected final SegmentMetadata.ComponentMetadataMap componentMetadatas;

    private final SSTableId<?> source;
    private final FileHandle graphHandle;
    private final OnDiskOrdinalsMap ordinalsMap;
    private final Set<FeatureId> features;
    private final ImmutableGraphIndex graph;
    private final boolean usesNVQ;
    private final VectorSimilarityFunction similarityFunction;
    @Nullable
    private final CompressedVectors compressedVectors;
    @Nullable
    private final ProductQuantization pq;
    @Nullable
    private final AsymmetricHashing ash;
    private final VectorCompression compression;
    final boolean unitVectors; // whether the compressed vectors were all unit length when written

    private final ExplicitThreadLocal<GraphSearcherAccessManager> searchers;

    // The values reported to columnQueryMetrics when the graph was loaded. close() subtracts exactly these, since
    // the live values can grow while the graph is open (e.g. the compressed vectors' ramBytesUsed() counts PQ
    // scoring tables once a search creates them).
    private final long metricsQuantizationBytes;
    private final long metricsOrdinalsMapBytes;
    private final long metricsVectorsLoaded;

    public CassandraDiskAnn(SSTableContext sstableContext, SegmentMetadata segmentMetadata, PerIndexFiles indexFiles, IndexContext context, OrdinalsMapFactory omFactory) throws IOException
    {
        this.source = sstableContext.sstable().getId();
        this.componentMetadatas = segmentMetadata.componentMetadatas;
        this.indexFiles = indexFiles;
        this.columnQueryMetrics = (ColumnQueryMetrics.VectorIndexMetrics) context.getColumnQueryMetrics();

        similarityFunction = context.getIndexWriterConfig().getSimilarityFunction();

        SegmentMetadata.ComponentMetadata termsMetadata = this.componentMetadatas.get(IndexComponentType.TERMS_DATA);
        graphHandle = indexFiles.termsData();
        var rawGraph = OnDiskGraphIndex.load(graphHandle::createReader, termsMetadata.offset, false);
        features = rawGraph.getFeatureSet();
        graph = rawGraph;
        usesNVQ = features.contains(FeatureId.NVQ_VECTORS);

        // This is helpful for understanding what features are enabled for a given index. Features is an EnumSet
        // so the toString() method will print all the enabled features.
        logger.debug("Opened graph for {} for sstable row id offset {} with {} features", source, segmentMetadata.segmentRowIdOffset, features);

        // ASH codes have their own component; PQ codes, or none, are in the PQ component
        IndexComponentType codesComponent = this.componentMetadatas.getOptional(IndexComponentType.ASH) != null ? IndexComponentType.ASH : IndexComponentType.PQ;
        long codesSegmentOffset = this.componentMetadatas.get(codesComponent).offset;
        try (FileHandle codesFile = codesComponent == IndexComponentType.ASH ? indexFiles.ash() : indexFiles.pq();
             RandomAccessReader reader = codesFile.createReader())
        {
            reader.seek(codesSegmentOffset);
            var version = PQVersion.V0;
            if (reader.readInt() == PQ_MAGIC)
            {
                version = PQVersion.values()[reader.readInt()];
                assert PQVersion.V1.compareTo(version) >= 0 : String.format("Old PQ version %s written with PQ_MAGIC!?", version);
                unitVectors = reader.readBoolean();
            }
            else
            {
                unitVectors = true;
                reader.seek(codesSegmentOffset);
            }

            VectorCompression.CompressionType compressionType = VectorCompression.CompressionType.values()[reader.readByte()];
            if (features.contains(FeatureId.FUSED_PQ))
            {
                assert compressionType == VectorCompression.CompressionType.PRODUCT_QUANTIZATION;
                compressedVectors = null;
                // don't load full PQVectors, all we need is the metadata from the PQ at the start
                pq = ProductQuantization.load(reader);
                ash = null;
                compression = new VectorCompression(VectorCompression.CompressionType.PRODUCT_QUANTIZATION,
                                                    graph.getDimension() * Float.BYTES,
                                                    pq.compressedVectorSize());
            }
            else if (features.contains(FeatureId.FUSED_ASH))
            {
                assert compressionType == VectorCompression.CompressionType.ASH;
                compressedVectors = null;
                pq = null;
                // the graph holds the codes and the model, which the component holds too
                ash = ((FusedASH) rawGraph.getFeatures().get(FeatureId.FUSED_ASH)).getASH();
                compression = new VectorCompression(VectorCompression.CompressionType.ASH,
                                                    graph.getDimension() * Float.BYTES,
                                                    ash.compressedVectorSize());
            }
            else
            {
                if (compressionType == VectorCompression.CompressionType.PRODUCT_QUANTIZATION)
                {
                    compressedVectors = PQVectors.load(reader, reader.getFilePointer());
                    pq = ((PQVectors) compressedVectors).getCompressor();
                    ash = null;
                    compression = new VectorCompression(compressionType,
                                                        compressedVectors.getOriginalSize(),
                                                        compressedVectors.getCompressedSize());
                }
                else if (compressionType == VectorCompression.CompressionType.ASH)
                {
                    compressedVectors = ASHVectors.load(reader);
                    pq = null;
                    ash = ((ASHVectors) compressedVectors).getCompressor();
                    compression = new VectorCompression(compressionType,
                                                        compressedVectors.getOriginalSize(),
                                                        compressedVectors.getCompressedSize());
                }
                else
                {
                    compressedVectors = null;
                    pq = null;
                    ash = null;
                    compression = VectorCompression.NO_COMPRESSION;
                }
            }
        }

        // a graph of format 7, the first with ASH codes, records its similarity when it knows it
        if (ash != null && (ash.originalDimension != graph.getDimension()
                            || ash.similarityFunction() != similarityFunction
                            || (rawGraph.similarityFunction() != null && rawGraph.similarityFunction() != similarityFunction)
                            || (compressedVectors != null && compressedVectors.count() != graph.getIdUpperBound())))
        {
            FileUtils.closeQuietly(graphHandle);
            throw new CorruptIndexException(String.format("ASH model of %d dimensions with similarity %s and %d codes doesn't match " +
                                                          "a graph of %d dimensions and %d nodes with similarity %s for an index with similarity %s",
                                                          ash.originalDimension, ash.similarityFunction(),
                                                          compressedVectors == null ? graph.getIdUpperBound() : compressedVectors.count(),
                                                          graph.getDimension(), graph.getIdUpperBound(), rawGraph.similarityFunction(),
                                                          similarityFunction),
                                            source.toString());
        }

        SegmentMetadata.ComponentMetadata postingListsMetadata = this.componentMetadatas.get(IndexComponentType.POSTING_LISTS);
        ordinalsMap = omFactory.create(indexFiles.postingLists(), postingListsMetadata.offset, postingListsMetadata.length);
        if (ordinalsMap.getStructure() == Structure.ZERO_OR_ONE_TO_MANY)
            logger.warn("Index {} has structure ZERO_OR_ONE_TO_MANY, which requires on reading the on disk row id" +
                        " to ordinal mapping for each search. This will be slower.", source);

        searchers = ExplicitThreadLocal.withInitial(() -> new GraphSearcherAccessManager(new GraphSearcher(graph)));

        // Record metrics for this graph
        metricsQuantizationBytes = compressedVectors == null ? 0 : compressedVectors.ramBytesUsed();
        metricsOrdinalsMapBytes = ordinalsMap.cachedBytesUsed();
        metricsVectorsLoaded = graph.size(0);
        columnQueryMetrics.onGraphLoaded(metricsQuantizationBytes, metricsOrdinalsMapBytes, metricsVectorsLoaded);
    }

    public Structure getPostingsStructure()
    {
        return ordinalsMap.getStructure();
    }

    @FunctionalInterface
    public interface OrdinalsMapFactory {
        OnDiskOrdinalsMap create(FileHandle handle, long offset, long length);
    }

    public ProductQuantization getPQ()
    {
        assert compression.type == VectorCompression.CompressionType.PRODUCT_QUANTIZATION;
        assert pq != null;
        return pq;
    }

    public AsymmetricHashing getAsh()
    {
        assert compression.type == VectorCompression.CompressionType.ASH;
        assert ash != null;
        return ash;
    }

    public long ramBytesUsed()
    {
        return graph.ramBytesUsed() + compressedVectorBytes();
    }

    private long compressedVectorBytes()
    {
        // compressedVectors counts the pq internally, so only count pq if compressedVectors is null. The graph counts
        // a fused ASH model.
        return compressedVectors == null
               ? pq == null ? 0 : pq.ramBytesUsed()
               : compressedVectors.ramBytesUsed();
    }

    public int size()
    {
        // The base layer of the graph has all nodes.
        return graph.size(0);
    }

    /**
     * @param queryVector the query vector
     * @param limit the number of results to look for in the index (>= limit)
     * @param rerankK the number of quantized results to look for in the index (>= limit or <= 0). If rerankK is
     *                non-positive, then we will use limit as the value and will skip reranking. Rerankless search
     *                only applies when the graph has compressed vectors.
     * @param threshold the minimum similarity score to accept
     * @param usePruning whether to use pruning to speed up the search
     * @param acceptBits a Bits indicating which row IDs are acceptable, or null if no constraints
     * @param context the query context, checked for the timeout before the search
     * @param nodesVisitedConsumer a consumer that will be called with the number of nodes visited during the search
     * @return Iterator of Row IDs associated with the vectors near the query. If a threshold is specified, only vectors
     * with a similarity score >= threshold will be returned.
     */
    public CloseableIterator<RowIdWithScore> search(VectorFloat<?> queryVector,
                                                    int limit,
                                                    int rerankK,
                                                    float threshold,
                                                    boolean usePruning,
                                                    Bits acceptBits,
                                                    QueryContext context,
                                                    IntConsumer nodesVisitedConsumer)
    {
        VectorValidation.validateIndexable(queryVector, similarityFunction);
        // a query can search many segments before it reads the results of any of them
        context.checkpoint();
        boolean isRerankless = rerankK <= 0;
        if (isRerankless)
            rerankK = limit;

        var graphAccessManager = searchers.get();
        var searcher = graphAccessManager.get();
        // This searcher is reused across searches. We set here every time to ensure it is configured correctly
        // for this search. Note that resume search in AutoResumingNodeScoreIterator will continue to use this setting.
        searcher.usePruning(usePruning);
        SearchScoreProvider ssp = null;
        try
        {
            ssp = scoreProviderFor((ImmutableGraphIndex.ScoringView) searcher.getView(), queryVector, isRerankless);
            long start = nanoTime();
            var result = searcher.search(ssp, limit, rerankK, threshold, context.getAnnRerankFloor(), ordinalsMap.ignoringDeleted(acceptBits));
            long elapsed = nanoTime() - start;
            if (V3OnDiskFormat.ENABLE_RERANK_FLOOR)
                context.updateAnnRerankFloor(result.getWorstApproximateScoreInTopK());
            Tracing.trace("DiskANN search for {}/{} rerankless={}, usePruning={} visited {} nodes, reranked {} to return {} results from {}",
                          limit, rerankK, isRerankless, usePruning, result.getVisitedCount(), result.getRerankedCount(), result.getNodes().length, source);
            columnQueryMetrics.onSearchResult(result, elapsed, false);
            context.addAnnGraphSearchLatency(elapsed);
            boolean isScoreApproximate = usesNVQ || isRerankless;
            if (threshold > 0)
            {
                // Threshold based searches are comprehensive and do not need to resume the search.
                graphAccessManager.release();
                nodesVisitedConsumer.accept(result.getVisitedCount());
                var nodeScores = CloseableIterator.wrap(Arrays.stream(result.getNodes()).iterator());
                return new NodeScoreToRowIdWithScoreIterator(nodeScores, ordinalsMap.getRowIdsView(), isScoreApproximate);
            }
            else
            {
                var nodeScores = new AutoResumingNodeScoreIterator(searcher, graphAccessManager, result, context, columnQueryMetrics, nodesVisitedConsumer, limit, rerankK, false, source.toString());
                return new NodeScoreToRowIdWithScoreIterator(nodeScores, ordinalsMap.getRowIdsView(), isScoreApproximate);
            }
        }
        catch (Throwable t)
        {
            // If we don't release it, we'll never be able to aquire it, so catch and rethrow Throwable.
            graphAccessManager.forceRelease();
            // the search may have failed before taking ownership of the score functions
            if (ssp != null)
                ssp.release();
            throw t;
        }
    }

    /**
     * The score provider for a search of {@code queryVector} on {@code view}: fused PQ or ASH, exact (no compression),
     * or PQ or ASH with an exact reranker unless the search is rerankless.
     */
    private SearchScoreProvider scoreProviderFor(ImmutableGraphIndex.ScoringView view, VectorFloat<?> queryVector, boolean isRerankless)
    {
        SearchScoreProvider ssp;
        if (features.contains(FeatureId.FUSED_PQ) || features.contains(FeatureId.FUSED_ASH))
        {
            var rr = isRerankless ? null : view.rerankerFor(queryVector, similarityFunction);
            var asf = view.approximateScoreFunctionFor(queryVector, similarityFunction);
            ssp = new DefaultSearchScoreProvider(asf, rr);
        }
        else if (compressedVectors == null)
        {
            // no compression, so we ignore isRerankless (except for setting rerankK to limit)
            ssp = new DefaultSearchScoreProvider(view.rerankerFor(queryVector, similarityFunction));
        }
        else
        {
            // unit vectors defined with dot product should switch to cosine similarity for compressed
            // comparisons, since the compression does not maintain unit length; ASH scores dot products
            VectorSimilarityFunction sf = unitVectors && similarityFunction == VectorSimilarityFunction.DOT_PRODUCT
                                          && compression.type == VectorCompression.CompressionType.PRODUCT_QUANTIZATION
                                          ? VectorSimilarityFunction.COSINE
                                          : similarityFunction;
            var rr = isRerankless ? null : view.rerankerFor(queryVector, similarityFunction);
            var asf = compressedVectors.precomputedScoreFunctionFor(queryVector, sf);
            ssp = new DefaultSearchScoreProvider(asf, rr);
        }
        return ssp;
    }

    public VectorCompression getCompression()
    {
        return compression;
    }

    public CompressedVectors getCompressedVectors()
    {
        return compressedVectors;
    }

    public void close() throws IOException
    {
        FileUtils.close(ordinalsMap, searchers, graph, graphHandle);
        columnQueryMetrics.onGraphClosed(metricsQuantizationBytes, metricsOrdinalsMapBytes, metricsVectorsLoaded);
    }

    public OrdinalsView getOrdinalsView()
    {
        return ordinalsMap.getOrdinalsView();
    }

    public ImmutableGraphIndex.ScoringView getView()
    {
        return (ImmutableGraphIndex.ScoringView) graph.getView();
    }

    public boolean usesNVQ()
    {
        return usesNVQ;
    }

    public boolean containsUnitVectors()
    {
        return unitVectors;
    }

    /** The mean the segment's NVQ vectors are centered on. */
    @VisibleForTesting
    public VectorFloat<?> nvqMean()
    {
        if (!usesNVQ)
            throw new UnsupportedOperationException("This segment has no NVQ vectors");
        return ((NVQ) ((OnDiskGraphIndex) graph).getFeatures().get(FeatureId.NVQ_VECTORS)).getNVQuantization().globalMean;
    }

    public int maxDegree()
    {
        return graph.maxDegree();
    }
}
