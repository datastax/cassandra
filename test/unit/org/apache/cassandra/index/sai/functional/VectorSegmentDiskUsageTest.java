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

package org.apache.cassandra.index.sai.functional;

import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;

import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.Test;
import org.junit.runners.Parameterized;

import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.cql.VectorTester;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.data.Offset.offset;

/**
 * Compares the size of the first vector segment of an index build, written from memory, with the size of the second,
 * which reuses the first segment's PQ and is written by CompactionGraph.
 */
public class VectorSegmentDiskUsageTest extends VectorTester.Versioned
{
    private static final int DIMENSION = 64;
    private static final int ROWS_PER_SEGMENT = 1500;

    /**
     * EC writes the PQ codes to the PQ component, FB with FusedPQ to TERMS_DATA.
     */
    @Parameterized.Parameters(name = "version={0} enableNVQ={1} enableFused={2}")
    public static Collection<Object[]> data()
    {
        return data(v -> v.equals(Version.EC) || v.equals(Version.FB))
               .stream()
               .filter(p -> !(boolean) p[1] && (p[0].equals(Version.EC) || (boolean) p[2]))
               .collect(Collectors.toList());
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testSegmentsWithDuplicateVectors()
    {
        // the shared vector leaves too many holes for ONE_TO_MANY, so both segments are ZERO_OR_ONE_TO_MANY
        V5VectorPostingsWriter.GLOBAL_HOLES_ALLOWED = 0.0;

        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, PRIMARY KEY (pk, ck))");
        disableCompaction();

        // Both segments have the same vectors: one vector shared by the first rows, then MIN_PQ_ROWS - 1 distinct ones.
        int sharedRows = ROWS_PER_SEGMENT - CassandraOnHeapGraph.MIN_PQ_ROWS + 1;
        Vector<Float> sharedVector = randomVectorBoxed(DIMENSION);
        for (int i = 0; i < ROWS_PER_SEGMENT; i++)
        {
            Vector<Float> vector = i < sharedRows ? sharedVector : randomVectorBoxed(DIMENSION);
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", i, vector);
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", ROWS_PER_SEGMENT + i, vector);
        }
        flush();

        SegmentBuilder.updateLastValidSegmentRowId(ROWS_PER_SEGMENT - 1);
        String indexName = createVectorIndex("%s", "v");

        List<Segment> segments = Iterables.getOnlyElement(getIndexContext(indexName).getView().getIndexes()).getSegments();
        assertThat(segments).hasSize(2);
        Segment first = segments.get(0);
        Segment second = segments.get(1);

        assertThat(componentLength(second, IndexComponentType.PQ)).isEqualTo(componentLength(first, IndexComponentType.PQ));
        double termsRatio = (double) componentLength(second, IndexComponentType.TERMS_DATA) / componentLength(first, IndexComponentType.TERMS_DATA);
        assertThat(termsRatio).isCloseTo(1.0, offset(0.2));
    }

    private static long componentLength(Segment segment, IndexComponentType component)
    {
        return segment.metadata.componentMetadatas.get(component).length;
    }
}
