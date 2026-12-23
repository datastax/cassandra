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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import io.github.jbellis.jvector.quantization.AsymmetricHashing;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.CompactionGraph;
import org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil;
import org.apache.cassandra.index.sai.disk.vector.MemtableVectorType;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.util.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Indexes with ASH quantization: flushes, index builds and compactions write ASH codes, starting from the newest
 * flushed segment's model when it matches.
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

    /** As {@link #assertCodesOnlyInAshComponent(IndexContext)}, for files of a version other than the selected one. */
    private void assertCodesOnlyInAshComponent(IndexContext context, Version filesVersion)
    {
        Version selected = SAIUtil.currentVersion();
        SAIUtil.setCurrentVersion(filesVersion);
        assertCodesOnlyInAshComponent(context);
        SAIUtil.setCurrentVersion(selected);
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
    public void ashIndexFindsStoredVectors()
    {
        // A memtable index of an ASH index builds and searches as memtable_index.vector_type sets (full precision by
        // default); a flushed segment searches with the ASH codes written at flush. Centered random unit vectors of 64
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
                // a flushed ASH segment reranks with NVQ only when NVQ is enabled for flushes too
                assertEquals(JVectorVersionUtil.shouldWriteNVQ(64, version) && JVectorVersionUtil.FLUSH_ENABLE_NVQ,
                             searcher.graph.usesNVQ());
            }
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashIndexEncodesAtFlushWhateverMemtableVectorType()
    {
        // Whatever memtable_index.vector_type is, an ASH index's flush encodes ASH, as PQ indexes do: the first with a
        // model trained on the memtable's vectors, later ones with the newest flushed model.
        String previous = CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.getString();
        try
        {
            for (MemtableVectorType type : MemtableVectorType.values())
            {
                CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.setString(type.name());
                createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
                createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                            "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");
                var context = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next()).getIndexContext();
                assertEquals(type.name(), MemtableVectorType.effective() != MemtableVectorType.FP32_COPY,
                             new CassandraOnHeapGraph<>(context, true, getCurrentColumnFamilyStore().getCurrentMemtable()).hasStreamingIndex());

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
        }
        finally
        {
            CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.setString(previous);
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
        // of the segment's vectors and encodes them all at write.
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
    public void ashIndexBuildWithFewVectors()
    {
        // The rows of the partition are in clustering order: every one of the first 200 has a vector, some of them
        // repeated, and then only one in 50 has.
        createTable("CREATE TABLE %s (p int, c int, v int, vec vector<float, 64>, PRIMARY KEY(p, c))");
        disableCompaction();
        Map<Integer, float[]> vectors = new TreeMap<>();
        for (int c = 0; c < 5000; c++)
        {
            execute("INSERT INTO %s (p, c, v) VALUES (0, ?, ?)", c, c);
            if (c >= 200 && c % 50 != 0)
                continue;
            float[] v = c < 200 && c % 10 == 9 ? vectors.get(c - 1) : centeredVector(64);
            normalize(v);
            vectors.put(c, v);
            execute("INSERT INTO %s (p, c, vec) VALUES (0, ?, ?)", c, vector(v));
        }
        flush();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");

        int found = 0;
        for (Map.Entry<Integer, float[]> entry : vectors.entrySet())
        {
            // from rows to vectors
            assertRows(execute("SELECT c FROM %s WHERE v = ? ORDER BY vec ANN OF ? LIMIT 1", entry.getKey(), vector(entry.getValue())),
                       row(entry.getKey()));
            // from vectors to rows
            for (UntypedResultSet.Row row : execute("SELECT c FROM %s ORDER BY vec ANN OF ? LIMIT 10", vector(entry.getValue())))
                if (row.getInt("c") == entry.getKey())
                    found++;
        }
        assertThat((double) found / vectors.size()).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void ashCompactionGraphCountsItsCodes() throws IOException
    {
        createTable("CREATE TABLE %s (pk int, vec vector<float, 64>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' " +
                    "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'dot_product'}");
        IndexContext context = ((StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next()).getIndexContext();
        Descriptor descriptor = new Descriptor(new File(Files.createTempDirectory("VectorAshTest")), KEYSPACE, currentTable(), new SequenceBasedSSTableId(1));
        IndexComponents.ForWrite components = IndexDescriptor.empty(descriptor).newPerIndexComponentsForWrite(context);
        try (CompactionGraph graph = new CompactionGraph(components, null, false, 1000, true))
        {
            // all rows have vectors so far, so row ids are the ordinals: the rows that repeat a vector leave holes, whose
            // codes, of at least a bit per dimension, count
            ByteBuffer repeated = VectorType.getInstance(FloatType.instance, 64).decomposeAsFloat(centeredVector(64));
            long first = graph.maybeAddVector(repeated.duplicate(), 0).bytesUsed;
            for (int row = 1; row < 1000; row++)
                graph.maybeAddVector(repeated.duplicate(), row);
            assertThat(addRandomVector(graph, 1000)).isGreaterThanOrEqualTo(first + 999 * 64 / Byte.SIZE);

            // rows without vectors leave none
            assertEquals(first, addRandomVector(graph, 100_000));
            assertEquals(first, addRandomVector(graph, 200_000));
            graph.flush();
            assertThat(graph.ramBytesUsed()).isLessThan(1 << 20);
        }
    }

    private static long addRandomVector(CompactionGraph graph, int row) throws IOException
    {
        return graph.maybeAddVector(VectorType.getInstance(FloatType.instance, 64).decomposeAsFloat(centeredVector(64)), row).bytesUsed;
    }

    @Test
    public void ashMaximumNodeConnectionsIsHalfTheGraphDegree()
    {
        // ASH indexes read maximum_node_connections as every other vector index does: half of the graph degree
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
        assertEquals(48, sai.getIndexContext().getIndexWriterConfig().getAnnMaxDegree());
        for (var index : sai.getIndexContext().getView().getIndexes())
            for (var segment : index.getSegments())
                assertEquals(48, ((V2VectorIndexSearcher) segment.getIndexSearcher()).graph.maxDegree());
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
    public void ashIndexKeepsWritingAshAfterReturningToGa()
    {
        // A node that wrote ASH segments on ha and is set back to ga keeps flushing, compacting and searching the table
        // in the version of its segments, since ga can't write its ASH index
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

        Version current = SAIUtil.currentVersion();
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
        verifySAIVersionInUse(current);
        assertCodesOnlyInAshComponent(context, current);

        compact();
        simulateNodeRestart();
        verifySAIVersionInUse(current);
        assertCodesOnlyInAshComponent(context, current);
        assertThat(fractionFindingThemselves(vectors)).isGreaterThanOrEqualTo(0.9);
    }

    @Test
    public void onlyTablesWithAshIndexesLeaveGa()
    {
        // on ga, a table with an ASH index is written in a version with ASH even before it has any segment, while a
        // table with a PQ index stays on ga
        String ashTable = createTable(SMALL_TABLE);
        createIndex(SMALL_ASH_INDEX);
        String pqTable = createTable(SMALL_TABLE);
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex'");
        SAIUtil.setCurrentVersion(Version.GA);
        for (String table : List.of(ashTable, pqTable))
        {
            execute("INSERT INTO " + KEYSPACE + '.' + table + " (p, c, v, vec) VALUES (1, 0, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
            flush(KEYSPACE, table);
        }
        verifySAIVersionInUse(KEYSPACE, ashTable, Version.LATEST);
        verifySAIVersionInUse(KEYSPACE, pqTable, Version.GA);
    }

    @Test
    public void ashIndexIsRefusedOverSSTablesOfAnOlderVersion()
    {
        // sstables whose index files are ga can't hold ASH, so they must be rewritten before an ASH index is created
        createTable(SMALL_TABLE);
        Version current = SAIUtil.currentVersion();
        SAIUtil.setCurrentVersion(Version.GA);
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (p, c, v, vec) VALUES (1, 0, 1, [1, 0, 0, 0, 0, 0, 0, 0])");
        flush();
        SAIUtil.setCurrentVersion(current);
        assertThatThrownBy(() -> createIndex(SMALL_ASH_INDEX))
        .hasMessageContaining(StorageAttachedIndex.ashUnsupportedByExistingVersionError(Version.GA));
    }

    @Test
    public void existingAshIndexDoesNotBlockSchemaChangesOnGa()
    {
        // the version check applies to new ASH indexes only, so other schema changes work after a return to ga
        createTable(SMALL_TABLE);
        createIndex(SMALL_ASH_INDEX);
        SAIUtil.setCurrentVersion(Version.GA);
        execute("ALTER TABLE %s ADD w int");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
    }

    /**
     * A random vector with components uniform on [-1, 1): centered, so that random unit vectors are nearly orthogonal,
     * as the recall checks in this class assume. {@code randomVector}'s components are all positive, which makes its
     * unit vectors cluster around one direction.
     */
    private static float[] centeredVector(int dimension)
    {
        var random = getRandom();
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

    private void assertQueryable(String index)
    {
        waitForIndexBuilds(index);
        assertTrue("Not queryable: " + getNotQueryableIndexes(), isIndexQueryable(KEYSPACE, index));
    }
}
