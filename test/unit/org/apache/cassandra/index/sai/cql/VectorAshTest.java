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

package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import io.github.jbellis.jvector.quantization.AsymmetricHashing;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.index.sai.disk.vector.VectorSourceModel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Indexes with ASH quantization: their memtable indexes build and search with ASH codes, flushes and compactions
 * write ASH codes, and new memtable indexes start with the newest flushed segment's model.
 */
@RunWith(Parameterized.class)
public class VectorAshTest extends VectorTester.VersionedWithChecksums
{
    private static final String SMALL_TABLE = "CREATE TABLE %s (p int, c int, v int, vec vector<float, 8>, PRIMARY KEY(p, c))";
    // the default similarity function, cosine
    private static final String SMALL_ASH_INDEX = "CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'quantization' : 'ash'}";

    @Parameterized.Parameters(name = "version={0} enableNVQ={1} enableFused={2}")
    public static Collection<Object[]> data()
    {
        return data(v -> v.onOrAfter(Version.ASH_EARLIEST));
    }

    @Test
    public void ashQuantizationRequiresAVersionWithAsh()
    {
        // ASH quantization is refused when the current on-disk format version predates ASH
        createTable("CREATE TABLE %s (pk int, vec vector<float, 4>, PRIMARY KEY(pk))");
        SAIUtil.setCurrentVersion(Version.GA);
        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                                             "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}"))
        .hasMessageContaining(StorageAttachedIndex.ashUnsupportedByCurrentVersionError(Version.GA));
    }

    @Test
    public void ashCodesAreWrittenToTheAshComponent()
    {
        // An ASH index writes its ASH model and codes to the ASH component, never to PQ, at flush and at
        // compaction, and searches read them back from there.
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");
        var context = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next()).getIndexContext();

        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < 2000; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
            if (i == 999)
                flush();
        }
        flush();
        assertCodesOnlyInAshComponent(context);

        compact();
        assertCodesOnlyInAshComponent(context);
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    private static List<AsymmetricHashing> segmentModels(IndexContext context)
    {
        var models = new ArrayList<AsymmetricHashing>();
        for (var index : context.getView().getIndexes())
            for (var segment : index.getSegments())
                models.add(((V2VectorIndexSearcher) segment.getIndexSearcher()).graph.getAsh());
        return models;
    }

    private void assertCodesOnlyInAshComponent(IndexContext context)
    {
        var files = indexFiles();
        assertThat(componentFiles(files, IndexComponentType.ASH, context)).isNotEmpty();
        assertThat(componentFiles(files, IndexComponentType.PQ, context)).isEmpty();
        for (var index : context.getView().getIndexes())
        {
            for (var segment : index.getSegments())
            {
                var graph = ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph;
                assertEquals(VectorCompression.CompressionType.ASH, graph.getCompression().type);
                // with enable_fused the graph holds the codes (FusedASH), and the ASH component only the model
                assertEquals(ENABLE_FUSED, graph.getCompressedVectors() == null);
            }
        }
    }

    @Test
    public void ashQuantizationOptionTest()
    {
        // quantization 'ash' is accepted as an index option and read into the index config
        createTable("CREATE TABLE %s (pk int, vec vector<float, 4>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");

        StorageAttachedIndex saiIndex =
        (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        assertEquals(IndexWriterConfig.Quantization.ASH, saiIndex.getIndexContext().getIndexWriterConfig().getQuantization());
    }

    @Test
    public void ashIndexFindsStoredVectors()
    {
        // With ASH quantization the memtable index builds and searches with ASH codes and reranks with the stored
        // vectors; a flushed segment searches with the ASH codes written at flush. Centered random unit vectors of 64
        // dimensions are nearly orthogonal, so a stored vector is its own nearest neighbor; graph search on random
        // vectors misses a few even with exact scores, so nearly all, not every one, must find themselves among their
        // 10 nearest, before and after the memtable is flushed.
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");

        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < 2000; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
        }

        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
        flush();
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        for (var index : sai.getIndexContext().getView().getIndexes())
            for (var segment : index.getSegments())
            {
                var searcher = (V2VectorIndexSearcher) segment.getIndexSearcher();
                assertEquals(VectorCompression.CompressionType.ASH, searcher.getCompression().type);
                // flushed and compacted ASH segments rerank with NVQ whenever NVQ is enabled for this version
                assertEquals(JVectorVersionUtil.shouldWriteNVQ(64, version), searcher.graph.usesNVQ());
            }
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashMemtableStartsWithFlushedModel()
    {
        // A new memtable index of an ASH index starts with the ASH model of the newest flushed segment, so only
        // an index with no flushed segment starts with exact scores.
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        var context = sai.getIndexContext();
        assertNull(new CassandraOnHeapGraph<>(context, true, null).liveIndexStartModel());

        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < 2000; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
        }
        flush();
        // A flush can write several sstables, each segment with its own model; the new index takes one of them.
        var segmentModels = new ArrayList<AsymmetricHashing>();
        for (var index : context.getView().getIndexes())
            for (var segment : index.getSegments())
                segmentModels.add(((V2VectorIndexSearcher) segment.getIndexSearcher()).graph.getAsh());
        var inherited = new CassandraOnHeapGraph<>(context, true, null).liveIndexStartModel();
        assertTrue(segmentModels.stream().anyMatch(m -> m == inherited));

        // The next memtable encodes with that model from its first vector, and searches find its vectors.
        for (int i = 2000; i < 2200; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
        }
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashWithFullPrecisionMemtablesEncodesAtFlush()
    {
        // Under live_index=fp an ASH index's memtable index keeps full precision, as PQ indexes do, and each
        // flush encodes ASH: the first with a model trained on the memtable's vectors, later ones with the newest
        // flushed model.
        String previous = CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.getString();
        CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.setString("fp");
        try
        {
            createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
            createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                        "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");
            var context = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next()).getIndexContext();
            assertFalse(new CassandraOnHeapGraph<>(context, true, getCurrentColumnFamilyStore().getCurrentMemtable()).hasCompressedLiveIndex());

            List<float[]> vectors = new ArrayList<>();
            for (int i = 0; i < 1000; i++)
            {
                float[] v = centeredVector(64);
                normalize(v);
                vectors.add(v);
                execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
            }
            flush();
            assertCodesOnlyInAshComponent(context);
            var firstModels = segmentModels(context);

            for (int i = 1000; i < 2000; i++)
            {
                float[] v = centeredVector(64);
                normalize(v);
                vectors.add(v);
                execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
            }
            flush();
            assertCodesOnlyInAshComponent(context);
            assertThat(firstModels).containsAll(segmentModels(context));
            assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
        }
        finally
        {
            CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.setString(previous);
        }
    }

    @Test
    public void ashCompactionWritesAshCodes()
    {
        // Compacting segments of an ASH index builds the new segment with the inherited ASH model, so it
        // searches with ASH codes too.
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");
        disableCompaction();

        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < 4000; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
            if (i == 1999)
                flush();
        }
        flush();
        compact();

        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        var indexes = sai.getIndexContext().getView().getIndexes();
        assertEquals(1, indexes.size());
        for (var index : indexes)
            for (var segment : index.getSegments())
            {
                var searcher = (V2VectorIndexSearcher) segment.getIndexSearcher();
                assertEquals(VectorCompression.CompressionType.ASH, searcher.getCompression().type);
                // flushed and compacted ASH segments rerank with NVQ whenever NVQ is enabled for this version
                assertEquals(JVectorVersionUtil.shouldWriteNVQ(64, version), searcher.graph.usesNVQ());
            }
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashCompactionWithRowsWithoutVectorsAndDuplicates()
    {
        // Compaction encodes ASH codes for every collected vector at once and then builds the graph, so rows without
        // a vector (ordinal holes) and rows sharing a vector (one node, several rows) must still search correctly.
        createTable("CREATE TABLE %s (pk int, val int, vec vector<float, 64>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");
        disableCompaction();

        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < 4000; i++)
        {
            if (i % 7 == 3)
            {
                vectors.add(null);
                execute("INSERT INTO %s (pk, val) VALUES (?, ?)", i, i);
            }
            else
            {
                float[] v = i % 11 == 5 ? vectors.get(i - 1) : centeredVector(64);
                if (v == null)
                    v = centeredVector(64);
                normalize(v);
                vectors.add(v);
                execute("INSERT INTO %s (pk, val, vec) VALUES (?, ?, ?)", i, i, vector(v));
            }
            if (i == 1999)
                flush();
        }
        flush();
        compact();

        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        assertEquals(1, sai.getIndexContext().getView().getIndexes().size());
        int found = 0, queries = 0;
        for (int i = 0; i < vectors.size(); i += 10)
        {
            if (vectors.get(i) == null)
                continue;
            queries++;
            for (var row : execute("SELECT pk FROM %s ORDER BY vec ANN OF ? LIMIT 10", vector(vectors.get(i))))
            {
                int pk = row.getInt("pk");
                if (pk == i || vectors.get(pk) == vectors.get(i))
                {
                    found++;
                    break;
                }
            }
        }
        assertThat((double) found / queries).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashIndexBuildTrainsItsModel()
    {
        // An index created over data already on disk has no model to inherit, so its build trains one on a sample
        // of the segment's vectors, encodes them all and builds the graph from those codes.
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        disableCompaction();
        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < 3000; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
        }
        flush();
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");

        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        int segments = 0;
        for (var index : sai.getIndexContext().getView().getIndexes())
            for (var segment : index.getSegments())
            {
                segments++;
                var searcher = (V2VectorIndexSearcher) segment.getIndexSearcher();
                assertEquals(VectorCompression.CompressionType.ASH, searcher.getCompression().type);
                assertEquals(JVectorVersionUtil.shouldWriteNVQ(64, version), searcher.graph.usesNVQ());
            }
        assertEquals(1, segments);
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashMaximumNodeConnectionsIsTheGraphDegree()
    {
        // For ASH indexes maximum_node_connections is the graph degree itself, as in JVector, not half of it
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product', 'maximum_node_connections' : '24'}");
        for (int i = 0; i < 1000; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
        }
        flush();
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        for (var index : sai.getIndexContext().getView().getIndexes())
            for (var segment : index.getSegments())
                assertEquals(24, ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph.maxDegree());
    }

    @Test
    public void quantizedDimsSetsTheCodeSize()
    {
        // quantized_dims sets the projected dimensions of the ASH codes, which flushed segments keep.
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'quantized_dims' : '48', 'similarity_function' : 'dot_product'}");

        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < 2000; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
        }
        flush();
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        for (var index : sai.getIndexContext().getView().getIndexes())
            for (var segment : index.getSegments())
                assertEquals(48, ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph.getAsh().quantizedDim);
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashWorksWithEverySimilarity()
    {
        // ASH models carry their similarity, so euclidean and cosine indexes flush, compact and search as dot product does
        for (String similarity : new String[]{ "euclidean", "cosine" })
        {
            createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
            createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                        "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : '" + similarity + "'}");
            disableCompaction();
            List<float[]> vectors = new ArrayList<>();
            for (int i = 0; i < 2000; i++)
            {
                float[] v = centeredVector(64);
                normalize(v);
                vectors.add(v);
                execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
                if (i == 999)
                    flush();
            }
            flush();
            compact();
            var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
            for (var index : sai.getIndexContext().getView().getIndexes())
                for (var segment : index.getSegments())
                    assertEquals(VectorCompression.CompressionType.ASH, ((V2VectorIndexSearcher) segment.getIndexSearcher()).getCompression().type);
            assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
        }
    }

    @Test
    public void ashSegmentsStayReadableAfterReturningToGa()
    {
        // A node that wrote ASH segments on ha and is set back to ga still searches them, since each segment keeps its
        // own version; it writes PQ from then on, and compaction turns the ASH segments into PQ.
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");
        disableCompaction();
        var context = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next()).getIndexContext();
        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < 2000; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
        }
        flush();
        assertCodesOnlyInAshComponent(context);

        SAIUtil.setCurrentVersion(Version.GA);
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
        for (int i = 2000; i < 3000; i++)
        {
            float[] v = centeredVector(64);
            normalize(v);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
        }
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
        flush();
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);

        compact();
        var indexes = context.getView().getIndexes();
        assertEquals(1, indexes.size());
        for (var index : indexes)
        {
            assertEquals(Version.GA, index.getVersion());
            for (var segment : index.getSegments())
            {
                var searcher = (V2VectorIndexSearcher) segment.getIndexSearcher();
                assertEquals(VectorCompression.CompressionType.PRODUCT_QUANTIZATION, searcher.getCompression().type);
                // PQ segments keep the PQ meaning of maximum_node_connections: twice the default 16
                assertEquals(32, searcher.graph.maxDegree());
            }
        }
        assertThat(componentFiles(indexFiles(), IndexComponentType.ASH, context)).isEmpty();
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashCosineIndexBuildWithRowWithoutVector()
    {
        // An index built over data on disk, with the default cosine similarity, where a row in the middle has no vector
        createTable(SMALL_TABLE);
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 0, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        execute("INSERT INTO %s (p, c, v) VALUES (1, 1, 3)");
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 2, 2, [0, 1, 0, 0, 0, 0, 0, 0])");
        flush();
        String index = createIndexAsync(SMALL_ASH_INDEX);
        assertQueryable(index);
        assertRows(execute("SELECT c FROM %s ORDER BY vec ANN OF [1, 0, 0, 0, 0, 0, 0, 0] LIMIT 1"), row(0));
    }

    @Test
    public void ashCosineCompactionWithDuplicateVector()
    {
        // A compaction, with the default cosine similarity, where two rows share a vector
        createTable(SMALL_TABLE);
        createIndex(SMALL_ASH_INDEX);
        disableCompaction();
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 0, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 1, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        flush();
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 2, 2, [0, 1, 0, 0, 0, 0, 0, 0])");
        flush();
        compact();
        assertRowsIgnoringOrder(execute("SELECT c FROM %s ORDER BY vec ANN OF [1, 0, 0, 0, 0, 0, 0, 0] LIMIT 2"), row(0), row(1));
    }

    @Test
    public void ashIndexBuildWithSparseRows()
    {
        // An index build where a wide partition has many rows without a vector between two rows with one, more rows
        // than the table's mean partition size predicts
        float[] first = unitVector(64);
        float[] last = unitVector(64);
        buildOverSparseRows(first, last, "'similarity_function' : 'dot_product'");
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY vec ANN OF ? LIMIT 1", vector(first)), row(10000, 0));
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY vec ANN OF ? LIMIT 1", vector(last)), row(10000, 1199));
    }

    @Test
    public void ashCosineIndexBuildWithInvalidVectorBeforeSparseRows()
    {
        // As above, with cosine similarity and a zero vector, which cosine can't index, in the first row
        float[] last = unitVector(64);
        buildOverSparseRows(new float[64], last, "'similarity_function' : 'cosine'");
        assertRows(execute("SELECT pk, ck FROM %s ORDER BY vec ANN OF ? LIMIT 1", vector(last)), row(10000, 1199));
    }

    @Test
    public void ashCosineIndexBuildOverSSTableWithOnlyInvalidVectors()
    {
        // An index built over an sstable whose only vector is a zero vector, which cosine can't index, and another
        // sstable with a valid vector
        createTable(SMALL_TABLE);
        disableCompaction();
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 0, 1, [0, 0, 0, 0, 0, 0, 0, 0])");
        execute("INSERT INTO %s (p, c, v) VALUES (1, 1, 1)");
        flush();
        execute("INSERT INTO %s (p, c, v, vec) VALUES (2, 0, 2, [1, 0, 0, 0, 0, 0, 0, 0])");
        flush();
        String index = createIndexAsync(SMALL_ASH_INDEX);
        assertQueryable(index);
        assertRows(execute("SELECT p, c FROM %s ORDER BY vec ANN OF [1, 0, 0, 0, 0, 0, 0, 0] LIMIT 2"), row(2, 0));
    }

    private void buildOverSparseRows(float[] first, float[] last, String similarity)
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 64>, PRIMARY KEY(pk, ck))");
        disableCompaction();
        for (int p = 0; p < 1000; p++)
            execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, 0, ?, ?)", p, p, vector(unitVector(64)));
        flush();
        execute("INSERT INTO %s (pk, ck, val, vec) VALUES (10000, 0, 0, ?)", vector(first));
        for (int c = 1; c < 1199; c++)
            execute("INSERT INTO %s (pk, ck, val) VALUES (10000, ?, ?)", c, c);
        execute("INSERT INTO %s (pk, ck, val, vec) VALUES (10000, 1199, 1199, ?)", vector(last));
        flush();
        String index = createIndexAsync("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                                        "WITH OPTIONS = {'quantization' : 'ash', " + similarity + '}');
        assertQueryable(index);
    }

    @Test
    public void ashIndexOnSSTablesWithGaIndexes()
    {
        // An ASH index created after the version changed to ha, over sstables that have ga indexes, writes their
        // components in ga, without ASH codes
        SAIUtil.setCurrentVersion(Version.GA);
        createTable(SMALL_TABLE);
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 0, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 1, 2, [0, 1, 0, 0, 0, 0, 0, 0])");
        flush();
        SAIUtil.setCurrentVersion(version);
        String index = createIndexAsync(SMALL_ASH_INDEX);
        assertQueryable(index);
        String scalarIndex = createIndexAsync("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");
        assertQueryable(scalarIndex);
        assertRows(execute("SELECT c FROM %s ORDER BY vec ANN OF [1, 0, 0, 0, 0, 0, 0, 0] LIMIT 1"), row(0));
        assertRows(execute("SELECT c FROM %s WHERE c = 1"), row(1));
        var context = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index)).getIndexContext();
        for (var sstableIndex : context.getView().getIndexes())
        {
            assertEquals(Version.GA, sstableIndex.getVersion());
            for (var segment : sstableIndex.getSegments())
                assertThat(((V2VectorIndexSearcher) segment.getIndexSearcher()).getCompression().type).isNotEqualTo(VectorCompression.CompressionType.ASH);
        }
        // the segment metadata names the version older releases read it as
        var scalarContext = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(scalarIndex)).getIndexContext();
        for (var sstableIndex : scalarContext.getView().getIndexes())
        {
            assertEquals(Version.GA, sstableIndex.getVersion());
            for (var segment : sstableIndex.getSegments())
                assertEquals(Version.GA, segment.metadata.termsDistribution.indexVersion);
        }
    }

    @Test
    public void ashFlushAfterSelectorReturnsToGa()
    {
        // A version selector changed at runtime, as a custom selector can be, from ha to ga: the index keeps the
        // version it was created with, and new memtables write what ga requires, PQ codes with the PQ graph degree
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'quantization' : 'ash'}");
        SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(Version.GA, Map.of()));
        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < CassandraOnHeapGraph.MIN_PQ_ROWS; i++)
        {
            float[] v = unitVector(64);
            vectors.add(v);
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, vector(v));
        }
        flush();
        var context = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index)).getIndexContext();
        for (var sstableIndex : context.getView().getIndexes())
        {
            assertEquals(Version.GA, sstableIndex.getVersion());
            for (var segment : sstableIndex.getSegments())
            {
                var graph = ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph;
                assertEquals(VectorCompression.CompressionType.PRODUCT_QUANTIZATION, graph.getCompression().type);
                assertEquals(ENABLE_FUSED, graph.getCompressedVectors() == null);
                assertEquals(32, graph.maxDegree());
            }
        }
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashFlushAfterSelectorDropsBelowNvq()
    {
        // A memtable that started on ha and is flushed after the selector moved to db, whose JVector format has no NVQ
        // and whose postings are V2, with two rows sharing a vector and a row without one
        createTable(SMALL_TABLE);
        createIndex(SMALL_ASH_INDEX);
        for (int c = 0; c < 100; c++)
            execute("INSERT INTO %s (p, c, v, vec) VALUES (1, ?, 1, ?)", c, vector(unitVector(8)));
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 100, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 101, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        execute("INSERT INTO %s (p, c, v) VALUES (1, 102, 1)");
        SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(Version.DB, Map.of()));
        flush();
        assertRowsIgnoringOrder(execute("SELECT c FROM %s ORDER BY vec ANN OF [1, 0, 0, 0, 0, 0, 0, 0] LIMIT 2"), row(100), row(101));
    }

    @Test
    public void ashFlushOfExperimentalLiveIndexWithoutModel()
    {
        // An ASH index's memtable started on ga, where live_index=ash builds an experimental live index, flushed on ha
        // before that live index fixed a model
        String previous = CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.getString();
        CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.setString("ash");
        try
        {
            createTable(SMALL_TABLE);
            createIndex(SMALL_ASH_INDEX);
            SAIUtil.setCurrentVersion(Version.GA);
            execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 0, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
            SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(version, Map.of()));
            flush();
            reloadSSTableIndex();
            assertRows(execute("SELECT c FROM %s ORDER BY vec ANN OF [1, 0, 0, 0, 0, 0, 0, 0] LIMIT 1"), row(0));
        }
        finally
        {
            CassandraRelevantProperties.SAI_VECTOR_LIVE_INDEX.setString(previous);
        }
    }

    @Test
    public void ashFlushAfterSelectorMovesToHa()
    {
        // An index whose version is ga, with a selector changed to ha at runtime: the flush writes ASH codes, as its
        // sstable's version, ha, requires
        createTable(SMALL_TABLE);
        createIndex(SMALL_ASH_INDEX);
        SAIUtil.setCurrentVersion(Version.GA);
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 0, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(version, Map.of()));
        flush();
        reloadSSTableIndex();
        assertRows(execute("SELECT c FROM %s ORDER BY vec ANN OF [1, 0, 0, 0, 0, 0, 0, 0] LIMIT 1"), row(0));
    }

    @Test
    public void ashRebuildAfterReturningToGa()
    {
        // A node set back to ga rebuilds an ASH index on sstables written on ha in ha, with ASH codes
        createTable(SMALL_TABLE);
        String index = createIndex(SMALL_ASH_INDEX);
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 0, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 1, 2, [0, 1, 0, 0, 0, 0, 0, 0])");
        flush();
        SAIUtil.setCurrentVersion(Version.GA);
        rebuildIndexes(index);
        assertRows(execute("SELECT c FROM %s ORDER BY vec ANN OF [1, 0, 0, 0, 0, 0, 0, 0] LIMIT 1"), row(0));
    }

    @Test
    public void schemaChangesAfterReturningToGa()
    {
        // A node set back to ga accepts schema changes to a table with an ASH index
        createTable(SMALL_TABLE);
        createIndex(SMALL_ASH_INDEX);
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 0, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        flush();
        SAIUtil.setCurrentVersion(Version.GA);
        alterTable("ALTER TABLE %s ADD extra int");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        assertRows(execute("SELECT c FROM %s WHERE v = 1"), row(0));
    }

    private void assertQueryable(String index)
    {
        waitForIndexBuilds(index);
        assertTrue("Not queryable: " + getNotQueryableIndexes(), isIndexQueryable(KEYSPACE, index));
    }

    private static float[] unitVector(int dimension)
    {
        float[] v = centeredVector(dimension);
        normalize(v);
        return v;
    }

    @Test
    public void ashRerankKIsLinearInLimit()
    {
        // ASH reranks a fixed 24 candidates plus 2 per result, whatever the source model or code size.
        var ash = new VectorCompression(VectorCompression.CompressionType.ASH, 384 * Float.BYTES, 96);
        for (int limit : new int[]{ 1, 10, 100, 1000 })
            for (var model : VectorSourceModel.values())
                assertEquals(24 + 2 * limit, model.rerankKFor(limit, ash));
    }

    /**
     * A random vector with components uniform on [-1, 1): centered, so that random unit vectors are nearly orthogonal,
     * as the recall checks in this class assume. {@code randomVector}'s components are all positive, which makes its
     * unit vectors cluster around one direction.
     */
    private static float[] centeredVector(int dimension)
    {
        var random = ThreadLocalRandom.current();
        float[] v = new float[dimension];
        for (int i = 0; i < dimension; i++)
            v[i] = random.nextFloat() * 2 - 1;
        return v;
    }

    private double fractionFindingThemselves(List<float[]> vectors)
    {
        int found = 0, queries = 0;
        for (int i = 0; i < vectors.size(); i += 10, queries++)
        {
            for (var row : execute("SELECT pk FROM %s ORDER BY vec ANN OF ? LIMIT 10", vector(vectors.get(i))))
            {
                if (row.getInt("pk") == i)
                {
                    found++;
                    break;
                }
            }
        }
        return (double) found / queries;
    }
}
