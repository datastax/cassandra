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

package org.apache.cassandra.index.sai.cql;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Test;

import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.vector.CassandraDiskAnn;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.RandomAccessReader;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

// We do not parameterize this test because it is not intended to run multiple versions at once.
public class VectorIndexMixedVersionTest extends VectorTester
{
    // The magic number that starts the header of a JVector graph of file format 3 or later
    private static final int JVECTOR_MAGIC = 0xFFFF0D61;

    // Versions in random order
    final static List<Version> VERSIONS = getVersions();

    private static List<Version> getVersions()
    {
        // FA is excluded: it always has FusedPQ on and is superseded by FB.
        var versions = Version.ALL.stream()
                          .filter(v -> v.onOrAfter(Version.JVECTOR_EARLIEST))
                          .filter(v -> !v.equals(Version.FA))
                          .collect(Collectors.toList());
        Collections.shuffle(versions, getRandom().getRandom());
        logger.info("Running mixed version test with versions: {}", versions);
        return versions;
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
        SAIUtil.setEnableFused(false);
    }

    // CA has V2 postings and JVector format 2.
    @Test
    public void testBuildVectorIndexOnOlderSSTableWithV2Postings() throws IOException
    {
        testBuildVectorIndexOnSSTableOfOtherVersion(Version.CA, Version.EC, 2);
    }

    // EC has JVector format 4, without fused PQ.
    @Test
    public void testBuildVectorIndexOnOlderSSTableWithoutFusedPQ() throws IOException
    {
        testBuildVectorIndexOnSSTableOfOtherVersion(Version.EC, Version.GA, 4);
    }

    // FB has JVector format 6, and writes fused PQ when it is enabled.
    @Test
    public void testBuildVectorIndexOnNewerSSTableWithFusedPQ() throws IOException
    {
        SAIUtil.setEnableFused(true);
        testBuildVectorIndexOnSSTableOfOtherVersion(Version.FB, Version.EC, 6);
    }

    // EC has V5 postings and JVector format 4.
    @Test
    public void testBuildVectorIndexOnNewerSSTableWithV5Postings() throws IOException
    {
        testBuildVectorIndexOnSSTableOfOtherVersion(Version.EC, Version.DB, 4);
    }

    /**
     * Builds a vector index at {@code currentVersion} on an SSTable whose pre-existing SAI components are of {@code sstableVersion},
     * which its graphs must be written in, with JVector format {@code jvectorFormat}. The first segment builds its graph on heap and trains the PQ that the
     * second segment builds its graph with; the second segment has rows without a vector and duplicate vectors.
     */
    private void testBuildVectorIndexOnSSTableOfOtherVersion(Version sstableVersion, Version currentVersion, int jvectorFormat) throws IOException
    {
        SAIUtil.setCurrentVersion(sstableVersion);
        createTable("CREATE TABLE %s (pk int, ck int, vec vector<float, 8>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        int rowsPerSegment = CassandraOnHeapGraph.MIN_PQ_ROWS;
        int rows = 2 * rowsPerSegment;
        List<float[]> vectors = new ArrayList<>();
        int duplicate = -1;
        for (int ck = 0; ck < rows; ck++)
        {
            float[] vector;
            if (ck > rowsPerSegment && ck % 10 == 0)
                vector = null;
            else if (ck > rowsPerSegment && ck % 10 == 5)
            {
                vector = vectors.get(ck - 1);
                duplicate = ck;
            }
            else
                vector = randomVector(8);
            vectors.add(vector);
            execute("INSERT INTO %s (pk, ck, vec) VALUES (0, ?, ?)", ck, vector == null ? null : vector(vector));
        }
        flush();

        SAIUtil.setCurrentVersion(currentVersion);
        SegmentBuilder.updateLastValidSegmentRowId(rowsPerSegment);
        String index = createVectorIndex("%s", "vec", null, true);

        List<Segment> segments = new ArrayList<>();
        for (SSTableIndex sstableIndex : getIndexContext(index).getView().getIndexes())
            segments.addAll(sstableIndex.getSegments());
        assertEquals(2, segments.size());
        for (Segment segment : segments)
        {
            assertEquals(jvectorFormat, jvectorFileFormatVersion(segment));
            // Format 6 is only written here with fused PQ enabled, which fuses the trained PQ into the graph.
            assertEquals(jvectorFormat >= 6, graphFeatures(segment).contains(FeatureId.FUSED_PQ));
            // The PQ of format 2 has no magic number.
            if (jvectorFormat < 3)
                assertNotEquals(CassandraDiskAnn.PQ_MAGIC, firstPQInt(segment));
        }
        assertRows(execute("SELECT ck FROM %s ORDER BY vec ANN OF ? LIMIT 1", vector(vectors.get(0))), row(0));
        assertRows(execute("SELECT ck FROM %s ORDER BY vec ANN OF ? LIMIT 1", vector(vectors.get(rows - 1))), row(rows - 1));
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s ORDER BY vec ANN OF ? LIMIT 2", vector(vectors.get(duplicate))),
                                row(duplicate - 1), row(duplicate));
    }

    private static int jvectorFileFormatVersion(Segment segment) throws IOException
    {
        long offset = segment.metadata.componentMetadatas.get(IndexComponentType.TERMS_DATA).offset;
        try (FileHandle termsData = segment.indexFiles.termsData();
             RandomAccessReader reader = termsData.createReader())
        {
            reader.seek(offset);
            // The header of format 2 has no magic number and no version.
            return reader.readInt() == JVECTOR_MAGIC ? reader.readInt() : 2;
        }
    }

    private static Set<FeatureId> graphFeatures(Segment segment) throws IOException
    {
        long offset = segment.metadata.componentMetadatas.get(IndexComponentType.TERMS_DATA).offset;
        try (FileHandle termsData = segment.indexFiles.termsData();
             OnDiskGraphIndex graph = OnDiskGraphIndex.load(termsData::createReader, offset, false))
        {
            return graph.getFeatureSet();
        }
    }

    private static int firstPQInt(Segment segment) throws IOException
    {
        long offset = segment.metadata.componentMetadatas.get(IndexComponentType.PQ).offset;
        try (FileHandle pq = segment.indexFiles.pq();
             RandomAccessReader reader = pq.createReader())
        {
            reader.seek(offset);
            return reader.readInt();
        }
    }

    @Test
    public void testMultiVersionJVectorCompatibility()
    {
        createTable("CREATE TABLE %s (pk int, vec vector<float, 4>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex'");

        // Note that we do not test the multi-version path where compaction produces different sstables, which is
        // the norm in CNDB. If we had a way to compact individual sstables, we could.
        disableCompaction();

        for (var version : VERSIONS)
        {
            SAIUtil.setCurrentVersion(version);
            // Insert 2x the minimum number of rows to ensure we have enough for PQ training, even if there are
            // duplicate vectors.
            for (int i = 0; i < CassandraOnHeapGraph.MIN_PQ_ROWS * 2; i++)
                execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", i, randomVectorBoxed(4));
            flush();
        }

        // Run basic query to confirm we can, no need to validate results
        assertEquals(2, execute("SELECT pk FROM %s ORDER BY vec ANN OF [2.0, 2.0, 3.0, 4.0] LIMIT 2").size());

        // Confirm we can compact them all and run a query too
        compact();
        assertEquals(2, execute("SELECT pk FROM %s ORDER BY vec ANN OF [2.0, 2.0, 3.0, 4.0] LIMIT 2").size());
    }
}
