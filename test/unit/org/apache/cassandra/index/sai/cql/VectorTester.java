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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.apache.cassandra.cql3.CqlBuilder;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.FloatArray;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter;
import org.apache.cassandra.index.sai.disk.vector.ConcurrentVectorValues;
import org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;

import static org.assertj.core.api.Assertions.assertThat;

public class VectorTester extends SAITester
{
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();

    @Before
    public void setup() throws Throwable
    {
        // override maxBruteForceRows to a random number between 0 and 4 so that we make sure
        // the non-brute-force path gets called during tests (which mostly involve small numbers of rows)
        var n = getRandom().nextIntBetween(0, 4);
        setMaxBruteForceRows(n);
        // override the global holes allowed so that the one-to-many path gets exercised
        V5VectorPostingsWriter.GLOBAL_HOLES_ALLOWED = 1.0;
    }

    @After
    public void resetParallelEncodingWriting()
    {
        // Some tests enable parallel graph writing together with FusedPQ. Restore the default (disabled) so the
        // static flag does not leak into other test classes running in the same JVM.
        SAIUtil.setParallelEncodingWriting(false);
        SAIUtil.setParallelFlushWriting(false);
    }

    @After
    public void resetVectorSearchSettings()
    {
        // Restore what setup() overrides, so it does not leak into other test classes running in the same JVM.
        setMaxBruteForceRows(Integer.MAX_VALUE);
        V2VectorIndexSearcher.BRUTE_FORCE_EXPENSE_FACTOR = DatabaseDescriptor.getAnnBruteForceExpenseFactor();
        V5VectorPostingsWriter.GLOBAL_HOLES_ALLOWED =
            CassandraRelevantProperties.SAI_VECTOR_ORDINAL_HOLE_DENSITY_LIMIT.getDouble();
    }

    public static void setMaxBruteForceRows(int n)
    {
        V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = n;
        V2VectorIndexSearcher.BRUTE_FORCE_EXPENSE_FACTOR = 1.0;
        VectorMemtableIndex.GLOBAL_BRUTE_FORCE_ROWS = n;
    }

    public static double rawIndexedRecall(Collection<float[]> rawVectors, float[] rawQuery, List<float[]> result, int topK)
    {
        ConcurrentVectorValues vectorValues = new ConcurrentVectorValues(rawQuery.length);
        var q = vts.createFloatVector(rawQuery);
        int ordinal = 0;

        var graphBuilder = new GraphIndexBuilder(vectorValues,
                                                 VectorSimilarityFunction.COSINE,
                                                 16,
                                                 100,
                                                 1.2f,
                                                 1.4f,
                                                 false);

        for (float[] raw : rawVectors)
        {
            var v = vts.createFloatVector(raw);
            vectorValues.add(ordinal, v);
            graphBuilder.addGraphNode(ordinal++, v);
        }

        var results = GraphSearcher.search(q,
                                           topK,
                                           vectorValues,
                                           VectorSimilarityFunction.COSINE,
                                           graphBuilder.getGraph(),
                                           Bits.ALL);

        var nearestNeighbors = new ArrayList<float[]>();
        for (var ns : results.getNodes())
            nearestNeighbors.add(((FloatArray) vectorValues.getVector(ns.node)).array());

        return recallMatch(nearestNeighbors, result, topK);
    }

    public static double recallMatch(List<float[]> expected, List<float[]> actual, int topK)
    {
        if (expected.isEmpty() && actual.isEmpty())
            return 1.0;

        int matches = 0;
        for (float[] in : expected)
        {
            for (float[] out : actual)
            {
                if (Arrays.compare(in, out) == 0)
                {
                    matches++;
                    break;
                }
            }
        }

        return (double) matches / topK;
    }

    protected void verifyChecksum()
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(currentTable());
        cfs.indexManager.listIndexes().stream().forEach(index -> {
            try
            {
                var indexContext = (IndexContext) FieldUtils
                                                  .getDeclaredField(index.getClass(), "indexContext", true)
                                                  .get(index);
                logger.info("Verifying checksum for index {}", index.getIndexMetadata().name);
                boolean checksumValid = verifyChecksum(indexContext);
                assertThat(checksumValid).isTrue();
            }
            catch (IllegalAccessException e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    public static double computeRecall(List<float[]> vectors, float[] query, List<float[]> result, VectorSimilarityFunction vsf)
    {
        List<float[]> sortedVectors = new ArrayList<>(vectors);
        sortedVectors.sort((a, b) -> Double.compare(vsf.compare(vts.createFloatVector(b), vts.createFloatVector(query)),
                                                    vsf.compare(vts.createFloatVector(a), vts.createFloatVector(query))));

        assertThat(sortedVectors).containsAll(result);

        List<float[]> nearestNeighbors = sortedVectors.subList(0, result.size());

        int matches = 0;
        for (float[] in : nearestNeighbors)
        {
            for (float[] out : result)
            {
                if (Arrays.compare(in, out) == 0)
                {
                    matches++;
                    break;
                }
            }
        }

        return matches * 1.0 / result.size();
    }

    protected String vectorString(float[] vector)
    {
        return Arrays.toString(vector);
    }

    /**
     * Builds a CREATE CUSTOM INDEX DDL string for a vector column.
     * When {@code enableHierarchy} is true, {@code 'enable_hierarchy': 'true'} is appended to the
     * index options.
     *
     * <p>Callers that run with FusedPQ enabled <em>must</em> pass {@code true} here, because FusedPQ
     * requires the hierarchical graph. The two features are inseparable in production and must
     * always be co-tested.
     *
     * @param table the table placeholder, typically {@code "%s"}
     * @param column the vector column name
     * @param extraOptions a map of additional index options, or {@code null} for none
     * @param enableHierarchy whether to include {@code 'enable_hierarchy': 'true'} in the DDL
     */
    protected static String vectorIndexDDL(String table, String column, Map<String, String> extraOptions, boolean enableHierarchy)
    {
        Map<String, String> options = new LinkedHashMap<>();
        if (extraOptions != null)
            options.putAll(extraOptions);
        if (enableHierarchy)
            options.put("enable_hierarchy", "true");

        CqlBuilder builder = new CqlBuilder();
        builder.append("CREATE CUSTOM INDEX ON ")
               .append(table)
               .append('(')
               .append(column)
               .append(") USING 'StorageAttachedIndex'");
        if (!options.isEmpty())
            builder.append(" WITH OPTIONS = ").append(options);
        return builder.toString();
    }

    /**
     * Creates a vector index using {@link #vectorIndexDDL(String, String, Map, boolean)} and waits for it to become
     * queryable.
     *
     * @param table the table placeholder, typically {@code "%s"}
     * @param column the vector column name
     * @param extraOptions a map of additional index options, or {@code null} for none
     * @param enableHierarchy whether to include {@code 'enable_hierarchy': 'true'} in the DDL
     * @return the name of the created index
     */
    protected String createVectorIndex(String table, String column, Map<String, String> extraOptions, boolean enableHierarchy)
    {
        return createIndex(vectorIndexDDL(table, column, extraOptions, enableHierarchy));
    }

    /**
     * {@link VectorTester} parameterized for all {@link Version}s supporting vector indexes.
     */
    @Ignore
    @RunWith(Parameterized.class)
    public abstract static class Versioned extends VectorTester
    {
        @Parameterized.Parameter
        public Version version;

        @Parameterized.Parameter(1)
        public boolean ENABLE_NVQ;

        @Parameterized.Parameter(2)
        public boolean ENABLE_FUSED;

        @Parameterized.Parameters(name = "version={0} enableNVQ={1} enableFused={2}")
        public static Collection<Object[]> data()
        {
            return data(v -> true);
        }

        protected static Collection<Object[]> data(Predicate<Version> versionFilter)
        {
            // See Version file for explanation of changes associated with each version
            // FA is excluded: it always has FusedPQ on and is superseded by FB.
            return Version.ALL.stream()
                              .filter(v -> v.onOrAfter(Version.JVECTOR_EARLIEST))
                              .filter(versionFilter)
                              .filter(v -> !v.equals(Version.FA))
                              .flatMap(v -> {
                                  var enableNVQ = JVectorVersionUtil.versionSupportsNVQ(v)
                                                  ? new Boolean[]{ true, false }
                                                  : new Boolean[]{ false };
                                  // FB+ allows toggling FusedPQ via the flag, so test both values.
                                  // Pre-FA versions don't support FusedPQ at all.
                                  var enableFused = v.onOrAfter(Version.FB)
                                                    ? new Boolean[]{ true, false }
                                                    : new Boolean[]{ false };  // pre-FA: unsupported
                                  return Arrays.stream(enableNVQ).flatMap(nvq ->
                                                                          Arrays.stream(enableFused).map(fused -> new Object[]{ v, nvq, fused })
                                  );
                              }).collect(Collectors.toList());
        }

        @Before
        public void setCurrentVersion() throws Throwable
        {
            SAIUtil.setCurrentVersion(version);
        }

        @Before
        public void setEnableNVQ()
        {
            SAIUtil.setEnableNVQ(ENABLE_NVQ);
        }

        @Before
        public void setEnableFused()
        {
            SAIUtil.setEnableFused(ENABLE_FUSED);
        }

        @Before
        public void setParallelEncodingWriting()
        {
            // Enable parallel graph writing when running with FusedPQ (FB+ with ENABLE_FUSED=true)
            SAIUtil.setParallelEncodingWriting(ENABLE_FUSED);
            SAIUtil.setParallelFlushWriting(ENABLE_FUSED);
        }

        /**
         * Creates a vector index on the given column and waits for it to become queryable.
         * When {@link #ENABLE_FUSED} is true, {@code enable_hierarchy: true} is included so that
         * every FusedPQ run exercises the hierarchical graph code path — the two features must
         * always be tested together.
         *
         * @param table the table placeholder, typically {@code "%s"}
         * @param column the vector column name
         * @return the name of the created index
         */
        protected String createVectorIndex(String table, String column)
        {
            return createVectorIndex(table, column, null);
        }

        /**
         * Like {@link #createVectorIndex(String, String)} but merges additional index options.
         *
         * <p>Hierarchy should always be enabled when FusedPQ is active, so the two must always be
         * co-tested.
         *
         * @param table the table placeholder, typically {@code "%s"}
         * @param column the vector column name
         * @param extraOptions a map of additional index options, or {@code null} for none
         * @return the name of the created index
         */
        protected String createVectorIndex(String table, String column, Map<String, String> extraOptions)
        {
            // FusedPQ requires the hierarchical graph — always enable hierarchy together with fused.
            return createVectorIndex(table, column, extraOptions, ENABLE_FUSED);
        }

        /**
         * Like {@link #createVectorIndex(String, String, Map)} but does not wait for the index to become queryable.
         *
         * @param table the table placeholder, typically {@code "%s"}
         * @param column the vector column name
         * @param extraOptions a map of additional index options, or {@code null} for none
         * @return the name of the created index
         */
        protected String createVectorIndexAsync(String table, String column, Map<String, String> extraOptions)
        {
            return createIndexAsync(vectorIndexDDL(table, column, extraOptions, ENABLE_FUSED));
        }
    }

    /**
     * {@link Versioned} that verifies checksums on flushing and compaction.
     */
    abstract static class VersionedWithChecksums extends Versioned
    {
        @Override
        public void flush()
        {
            super.flush();
            verifyChecksum();
        }

        @Override
        public void compact()
        {
            super.compact();
            verifyChecksum();
        }
    }
}
