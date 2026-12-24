/*
 * Copyright DataStax, Inc.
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

package org.apache.cassandra.distributed.test.sai.features;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import com.google.common.base.Throwables;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.assertj.core.api.Assertions;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;

/**
 * Tests the availabilty of features in different versions of the SAI on-disk format in a multinode, multiversion cluster.
 * </p>
 * This is done with a 2-node cluster where the first node has the newer version of the SAI on-disk format and the
 * second node has the older version being tested configured as the default current version.
 * </p>
 * Additionally, there will be a keyspace per version configured to use that version on the second node instead of the
 * default one.
 */
public abstract class FeaturesVersionSupportTester extends TestBaseImpl
{
    private static final Map<String, Version> VERSIONS_PER_KEYSPACE = Version.ALL.stream().collect(Collectors.toMap(v -> "ks_" + v.toString(), v -> v));

    private static Version version;
    private static Cluster cluster;

    // To be called by inheritors in a method annotated with @BeforeClass
    protected static void initCluster(Version version) throws IOException
    {
        // Clean up any existing cluster from a previous test
        if (cluster != null)
        {
            cluster.close();
            cluster = null;
        }
        
        FeaturesVersionSupportTester.version = version;

        cluster = init(Cluster.build(2)
                              .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                              .start(), 1);

        for (String keyspace : VERSIONS_PER_KEYSPACE.keySet())
            cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
    }

    @Before
    public void before()
    {
        // The first node, which will be the coordinator in all tests, uses the latest version for all keyspaces
        cluster.get(1).runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.LATEST));

        setTestedVersionsOnSecondNode();


        // Set a comprehensive exception filter that covers all expected exceptions.
        // When testing with older SAI versions, index build failures can occur on either node.
        cluster.setUncaughtExceptionsFilter((i, t) -> {
            String className = t.getClass().getName();
            String message = t.getMessage() != null ? t.getMessage() : "";

            // Also check the cause if the exception is wrapped.
            Throwable cause = t.getCause();
            String causeMessage = cause != null && cause.getMessage() != null ? cause.getMessage() : "";

            // Filter index build failures wrapped in RuntimeException or ExecutionException.
            if ((t instanceof RuntimeException || t instanceof java.util.concurrent.ExecutionException) &&
                (message.contains("Failed to update views on column indexes") ||
                 causeMessage.contains("Failed to update views on column indexes")))
                return true;

            // Filter FeatureNeedsIndexRebuildException for both vector and BM25.
            if (className.contains("FeatureNeedsIndexRebuildException") &&
                (message.contains("does not support vector indexes") ||
                 message.contains("does not support quantization 'ash'") ||
                 message.contains("does not support BM25 scoring")))
                return true;

            return false;
        });
    }

    /** The second node uses the tested version as the default, and specific versions for known keyspaces. */
    private static void setTestedVersionsOnSecondNode()
    {
        String versionString = version.toString();
        cluster.get(2).runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.parse(versionString), VERSIONS_PER_KEYSPACE));
    }

    @AfterClass
    public static void cleanup()
    {
        if (cluster != null)
        {
            cluster.close();
            cluster = null;
        }
        version = null;
    }
    
    /**
     * Test that vector indexes are supported with on-disk format versions from {@link Version#CA}.
     * Nodes using older versions write tables with vector indexes in a version that supports them.
     * Nodes with a pre-existing index in a version that doesn't support ANN should fail their index build, although
     * the index will still exist.
     */
    @Test
    public void testANN()
    {
        test(this::testANN);
    }

    private void testANN(String keyspace, Version version)
    {
        // the case of an earlier keyspace sets the second node to the latest version
        setTestedVersionsOnSecondNode();
        cluster.schemaChange("CREATE TABLE " + keyspace + ".ann (k int PRIMARY KEY, x int, v vector<float, 2>)");

        ICoordinator coordinator = cluster.coordinator(1);
        coordinator.execute("INSERT INTO " + keyspace + ".ann (k, x, v) VALUES (0, 0, [1.0, 2.0])", ALL);
        coordinator.execute("INSERT INTO " + keyspace + ".ann (k, x, v) VALUES (1, 1, [2.0, 3.0])", ALL);
        coordinator.execute("INSERT INTO " + keyspace + ".ann (k, x, v) VALUES (2, 2, [3.0, 4.0])", ALL);
        coordinator.execute("INSERT INTO " + keyspace + ".ann (k, x, v) VALUES (3, 3, [4.0, 5.0])", ALL);
        // more partitions, without vectors, for the second node to have an sstable
        for (int k = 4; k < 20; k++)
            coordinator.execute("INSERT INTO " + keyspace + ".ann (k, x) VALUES (?, ?)", ALL, k, k);
        cluster.forEach(node -> node.flush(keyspace));
        String ks = keyspace;
        Assertions.assertThat(cluster.get(2).callOnInstance(() -> Keyspace.open(ks).getColumnFamilyStore("ann").getLiveSSTables().size()))
                  .isPositive();

        // The second node is on the tested version, which it doesn't use for the table if it can't write vectors.
        testANN(coordinator, keyspace, true);

        // Create a non-vector index with the tested version, so there are some per-sstable components around
        cluster.schemaChange("CREATE CUSTOM INDEX ON " + keyspace + ".ann(x) USING 'StorageAttachedIndex'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);

        // Set the version of the second node to the latest version, so all nodes are in the latest version,
        // but there is still a non-vector index with components on the tested version.
        cluster.get(2).runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.LATEST));
        testANN(coordinator, keyspace, version.onOrAfter(Version.JVECTOR_EARLIEST));
    }

    private void testANN(ICoordinator coordinator, String keyspace, boolean supported)
    {
        String createIndexQuery = "CREATE CUSTOM INDEX ann_idx ON " + keyspace + ".ann(v) USING 'StorageAttachedIndex' " +
                                  "WITH OPTIONS = {'similarity_function' : 'euclidean'}";
        String annSelectQuery = "SELECT k FROM " + keyspace + ".ann ORDER BY v ANN OF [2.5, 3.5] LIMIT 3";
        String annSelectQuery2 = "SELECT k FROM " + keyspace + ".ann ORDER BY v ANN OF [3.1, 4.1] LIMIT 3";
        String geoSelectQuery = "SELECT k FROM " + keyspace + ".ann WHERE GEO_DISTANCE(v, [2.5, 3.5]) < 157000";

        try
        {
            if (supported)
            {
                cluster.schemaChange(createIndexQuery);
                SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
                Assertions.assertThat(coordinator.execute(annSelectQuery, ALL)).hasNumberOfRows(3);
                assertRows(coordinator.execute(annSelectQuery2, ALL), row(2), row(3), row(1));
                Assertions.assertThat(coordinator.execute(geoSelectQuery, ALL)).hasNumberOfRows(2);
            }
            else
            {
                // Other indexes in node 2 use an old version that forces the new index to use that same old version,
                // which is too old to support indexes on vector columns.
                cluster.setUncaughtExceptionsFilter((i, t) -> i == 2 && Throwables.getStackTraceAsString(t).contains("does not support vector indexes"));
                cluster.schemaChange(createIndexQuery);
                await().dontCatchUncaughtExceptions()
                       .atMost(60, TimeUnit.SECONDS)
                       .untilAsserted(() -> SAIUtil.assertIndexBuildFailed(cluster.get(1), cluster.get(2), keyspace, "ann_idx"));

                // A rebuild on node 2 builds the index, and refuses the components of the old version
                String ks = keyspace;
                Assertions.assertThatThrownBy(() -> cluster.get(2).runOnInstance(() -> ColumnFamilyStore.rebuildSecondaryIndex(ks, "ann", "ann_idx")))
                          .hasStackTraceContaining("The SAI components written for the sstable use the on-disk format version");

                // Other schema changes of the table through node 2 aren't refused because of the failed index
                cluster.coordinator(2).execute("ALTER TABLE " + keyspace + ".ann ADD extra int", ALL);
            }
        }
        finally
        {
            cluster.schemaChange("DROP INDEX IF EXISTS " + keyspace + ".ann_idx");
        }
    }

    /**
     * A vector index created next to an index that the second node loaded with its version, even a partition-aware one
     * ({@link Version#AA}), is built on that node, which switches the table to a version that supports vectors.
     */
    @Test
    public void testANNNextToIndexOfOtherVersion()
    {
        String keyspace = "ks_mixed";
        String table = keyspace + ".mixed";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        cluster.schemaChange("CREATE TABLE " + table + " (pk int, ck int, n int, v vector<float, 2>, PRIMARY KEY (pk, ck))");
        cluster.schemaChange("CREATE CUSTOM INDEX mixed_n_idx ON " + table + "(n) USING 'StorageAttachedIndex'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        try
        {
            cluster.schemaChange("CREATE CUSTOM INDEX mixed_v_idx ON " + table + "(v) USING 'StorageAttachedIndex' " +
                                 "WITH OPTIONS = {'similarity_function' : 'euclidean'}");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);

            cluster.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, n, v) VALUES (0, 0, 1, [9, 9])", ALL);
            cluster.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, n, v) VALUES (0, 1, 1, [1, 1])", ALL);
            assertFilteredANNOnSecondNode(table);
            cluster.get(2).flush(keyspace);
            assertFilteredANNOnSecondNode(table);
        }
        finally
        {
            cluster.schemaChange("DROP KEYSPACE IF EXISTS " + keyspace);
        }
    }

    /**
     * Test that an index with ASH quantization, which needs {@link Version#ASH_EARLIEST}, is built on a node that uses
     * an older version, and that the node keeps flushing the table, even if the index build failed because the table has
     * an index in an older version.
     */
    @Test
    public void testASH()
    {
        String keyspace = "ks_ash";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        try
        {
            testASH(keyspace, "ash", false);
            testASH(keyspace, "ash_mixed", true);
        }
        finally
        {
            cluster.schemaChange("DROP KEYSPACE IF EXISTS " + keyspace);
        }
    }

    private void testASH(String keyspace, String table, boolean withOlderIndex)
    {
        String name = keyspace + '.' + table;
        String index = table + "_idx";
        cluster.schemaChange("CREATE TABLE " + name + " (pk int, ck int, x int, v vector<float, 8>, PRIMARY KEY (pk, ck))");
        if (withOlderIndex)
        {
            cluster.schemaChange("CREATE CUSTOM INDEX ON " + name + "(x) USING 'StorageAttachedIndex'");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        }
        insertVectorsAndFlush(keyspace, table, 0);

        // the first node, which uses the latest version, creates the index
        cluster.schemaChange("CREATE CUSTOM INDEX " + index + " ON " + name + "(v) USING 'StorageAttachedIndex' " +
                             "WITH OPTIONS = {'quantization' : 'ash', 'similarity_function' : 'euclidean'}");
        boolean supported = !withOlderIndex || version.onOrAfter(Version.ASH_EARLIEST);
        if (supported)
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        else
            await().atMost(60, TimeUnit.SECONDS)
                   .untilAsserted(() -> SAIUtil.assertIndexBuildFailed(cluster.get(1), cluster.get(2), keyspace, index));

        insertVectorsAndFlush(keyspace, table, 20);
        if (supported)
            Assertions.assertThat(cluster.get(2).executeInternal("SELECT ck FROM " + name + " ORDER BY v ANN OF [1, 1, 1, 1, 1, 1, 1, 1] LIMIT 10"))
                      .hasNumberOfRows(10);
    }

    /**
     * Inserts 20 rows on both nodes and checks that the second node flushes them. They are in one partition, for the
     * flush to write one sstable: a memtable's vector index can't be flushed to several, one per data directory.
     */
    private static void insertVectorsAndFlush(String keyspace, String table, int firstKey)
    {
        for (int k = firstKey; k < firstKey + 20; k++)
            cluster.coordinator(1).execute("INSERT INTO " + keyspace + '.' + table + " (pk, ck, x, v) VALUES (0, ?, ?, [" + k + ", 1, 2, 3, 4, 5, 6, 7])", ALL, k, k);
        cluster.forEach(node -> node.flush(keyspace));
        cluster.get(2).runOnInstance(() -> {
            View view = Keyspace.open(keyspace).getColumnFamilyStore(table).getTracker().getView();
            // a memtable whose flush failed stays among the flushing ones
            Assertions.assertThat(view.flushingMemtables).isEmpty();
            Assertions.assertThat(view.liveSSTables()).isNotEmpty();
        });
    }

    private static void assertFilteredANNOnSecondNode(String table)
    {
        for (String plan : new String[]{ "", " WITH optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}",
                                         " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}" })
        {
            String query = "SELECT ck FROM " + table + " WHERE n = 1 ORDER BY v ANN OF [1, 1] LIMIT 1" + plan;
            assertRows(cluster.get(2).executeInternal(query), row(1));
        }
    }

    /**
     * Test that BM25 queries are supported with on-disk format versions from {@link Version#EC}.
     * Older versions should reject BM25 queries with {@link RequestFailureReason#FEATURE_NEEDS_INDEX_REBUILD} errors.
     */
    @Test
    public void testBM25()
    {
        test(this::testBM25);
    }

    private void testBM25(String keyspace, Version version)
    {
        cluster.schemaChange("CREATE TABLE " + keyspace + ".bm25 (k int PRIMARY KEY, v text)");

        ICoordinator coordinator = cluster.coordinator(1);
        coordinator.execute("INSERT INTO " + keyspace + ".bm25 (k, v) VALUES (1, 'apple')", ALL);
        coordinator.execute("INSERT INTO " + keyspace + ".bm25 (k, v) VALUES (2, 'orange')", ALL);
        coordinator.execute("INSERT INTO " + keyspace + ".bm25 (k, v) VALUES (3, 'banana')", ALL);
        coordinator.execute("INSERT INTO " + keyspace + ".bm25 (k, v) VALUES (4, 'kiwi')", ALL);
        cluster.forEach(node -> node.flush(keyspace));

        String index = "bm25_idx";
        cluster.schemaChange("CREATE CUSTOM INDEX " + index + " ON " + keyspace + ".bm25(v) " +
                             "USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' " +
                             "WITH OPTIONS = {" +
                             "'index_analyzer': '{" +
                             "\"tokenizer\" : {\"name\" : \"standard\"}, " +
                             "\"filters\" : [{\"name\" : \"porterstem\"}]}'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);

        String query = "SELECT k FROM " + keyspace + ".bm25 ORDER BY v BM25 OF 'apple' LIMIT 3";

        if (version.onOrAfter(Version.BM25_EARLIEST))
        {
            Assertions.assertThat(coordinator.execute(query, ALL)).hasNumberOfRows(1);
        }
        else
        {
            Assertions.assertThatThrownBy(() -> coordinator.execute(query, ALL))
                      .hasMessageContaining(RequestFailureReason.FEATURE_NEEDS_INDEX_REBUILD.name());
        }

        // Test with the coordinator also using the tested version.
        // In this case the query will fail with a meaningful error message, instead of generic per-node error codes.
        String versionString = version.toString();
        cluster.get(1).runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.parse(versionString), VERSIONS_PER_KEYSPACE));
        if (version.onOrAfter(Version.BM25_EARLIEST))
        {
            Assertions.assertThat(coordinator.execute(query, ALL)).hasNumberOfRows(1);
        }
        else
        {
            Assertions.assertThatThrownBy(() -> coordinator.execute(query, ALL))
                      .hasMessageContaining(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25, index));
        }
        cluster.get(1).runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.LATEST));
    }

    /**
     * Test that index-time analyzers are supported with all on-disk format versions.
     */
    @Test
    public void testIndexAnalyzer()
    {
        test(this::testIndexAnalyzer);
    }

    private void testIndexAnalyzer(String keyspace, Version version)
    {
        cluster.schemaChange("CREATE TABLE " + keyspace + ".analyzer (k int PRIMARY KEY, v text)");

        ICoordinator coordinator = cluster.coordinator(1);
        coordinator.execute("INSERT INTO " + keyspace + ".analyzer (k, v) VALUES (0, 'Quick fox')", ALL);
        coordinator.execute("INSERT INTO " + keyspace + ".analyzer (k, v) VALUES (1, 'Lazy dogs')", ALL);
        cluster.forEach(node -> node.flush(keyspace));

        cluster.schemaChange("CREATE CUSTOM INDEX analyzer_idx ON " + keyspace + ".analyzer(v)" +
                             " USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'" +
                             "WITH OPTIONS = { 'index_analyzer': 'standard' }");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);

        Assertions.assertThat(coordinator.execute("SELECT * FROM " + keyspace + ".analyzer WHERE v = 'dogs'", ALL))
                  .hasNumberOfRows(1);
    }

    /**
     * Test that query-time analyzers are supported with all on-disk format versions.
     */
    @Test
    public void testQueryAnalyzer()
    {
        test(this::testQueryAnalyzer);
    }

    private void testQueryAnalyzer(String keyspace, Version version)
    {
        cluster.schemaChange("CREATE TABLE " + keyspace + ".q_analyzer (k int PRIMARY KEY, v text)");

        ICoordinator coordinator = cluster.coordinator(1);
        coordinator.execute("INSERT INTO " + keyspace + ".q_analyzer (k, v) VALUES (1, 'astra quick fox')", ALL);
        coordinator.execute("INSERT INTO " + keyspace + ".q_analyzer (k, v) VALUES (2, 'astra2 quick fox')", ALL);
        coordinator.execute("INSERT INTO " + keyspace + ".q_analyzer (k, v) VALUES (3, 'astra3 quick foxes')", ALL);
        cluster.forEach(node -> node.flush(keyspace));

        cluster.schemaChange("CREATE CUSTOM INDEX q_analyzer_idx ON " + keyspace + ".q_analyzer(v) " +
                             "USING 'StorageAttachedIndex' WITH OPTIONS = {" +
                             "'index_analyzer': '{" +
                             "  \"tokenizer\" : { \"name\" : \"whitespace\", \"args\" : {} }," +
                             "  \"filters\" : [ { \"name\" : \"lowercase\", \"args\": {} }, " +
                             "                  { \"name\" : \"edgengram\", \"args\": { \"minGramSize\":\"1\", \"maxGramSize\":\"30\" } }]," +
                             "  \"charFilters\" : []}', " +
                             "'query_analyzer': '{" +
                             "  \"tokenizer\" : { \"name\" : \"whitespace\", \"args\" : {} }," +
                             "  \"filters\" : [ {\"name\" : \"lowercase\",\"args\": {}} ]}'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);

        String query = "SELECT k FROM " + keyspace + ".q_analyzer WHERE v : ";
        Assertions.assertThat(coordinator.execute(query + "'ast'", ALL)).hasNumberOfRows(3);
        Assertions.assertThat(coordinator.execute(query + "'astra'", ALL)).hasNumberOfRows(3);
        Assertions.assertThat(coordinator.execute(query + "'astra2'", ALL)).hasNumberOfRows(1);
        Assertions.assertThat(coordinator.execute(query + "'fox'", ALL)).hasNumberOfRows(3);
        Assertions.assertThat(coordinator.execute(query + "'foxes'", ALL)).hasNumberOfRows(1);
    }

    private static void test(BiConsumer<String, Version> testMethod)
    {
        testMethod.accept(KEYSPACE, version);
        VERSIONS_PER_KEYSPACE.forEach(testMethod);
    }
}
