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

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.tracing.TracingTestImpl;
import org.assertj.core.api.Assertions;

import static org.apache.cassandra.config.CassandraRelevantProperties.CUSTOM_TRACING_CLASS;

public class QueryTracingTest extends SAITester
{
    private static TracingTestImpl tracing;

    @BeforeClass
    public static void setUpClass()
    {
        CUSTOM_TRACING_CLASS.setString("org.apache.cassandra.tracing.TracingTestImpl");
        SAITester.setUpClass();
        Tracing.instance.newSession(ClientState.forInternalCalls(), Tracing.TraceType.QUERY);
        tracing = (TracingTestImpl) Tracing.instance;
    }

    @AfterClass
    public static void tearDownClass()
    {
        tracing.stopSession();
        SAITester.tearDownClass();
    }

    @Test
    public void testTracing()
    {
        createTable("CREATE TABLE %s(k int PRIMARY KEY, n int, t text, at text, v vector<float,2>)");
        execute("INSERT INTO %s(k, n, t, at, v) VALUES (0, 0, 'hello', 'good bye', [1, 2])");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(at) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'");

        // queries on numeric index
        assertTraceHasPlan("SELECT * FROM %s WHERE n = 0",
                           "Filter n = 0",
                           "NumericIndexScan",
                           "predicate: Expression{name: n, op: EQ, lower: (0, true), upper: (0, true), exclusions: []}");
        assertTraceHasPlan("SELECT * FROM %s WHERE n > 0",
                           "Filter n > 0",
                           "NumericIndexScan",
                           "predicate: Expression{name: n, op: RANGE, lower: (0, false), upper: (null, false), exclusions: []}");
        assertTraceHasPlan("SELECT * FROM %s WHERE n < 0",
                           "Filter n < 0",
                           "NumericIndexScan",
                           "predicate: Expression{name: n, op: RANGE, lower: (null, false), upper: (0, false), exclusions: []}");
        assertTraceHasPlan("SELECT * FROM %s WHERE n >= 0",
                           "Filter n >= 0",
                           "NumericIndexScan",
                           "predicate: Expression{name: n, op: RANGE, lower: (0, true), upper: (null, false), exclusions: []}");
        assertTraceHasPlan("SELECT * FROM %s WHERE n <= 0",
                           "Filter n <= 0",
                           "NumericIndexScan",
                           "predicate: Expression{name: n, op: RANGE, lower: (null, false), upper: (0, true), exclusions: []}");
        assertTraceHasPlan("SELECT * FROM %s ORDER BY n LIMIT 10",
                           "NumericIndexScan",
                           "ordering: n ASC");

        // queries on literal index
        assertTraceHasPlan("SELECT * FROM %s WHERE t = 'hello'",
                           "Filter t = 'hello'",
                           "LiteralIndexScan",
                           "predicate: Expression{name: t, op: EQ, lower: (hello, true), upper: (hello, true), exclusions: []}");
        assertTraceHasPlan("SELECT * FROM %s ORDER BY t LIMIT 10",
                           "LiteralIndexScan",
                           "ordering: t ASC");

        // queries on analyzed index
        assertTraceHasPlan("SELECT * FROM %s WHERE at : 'good'",
                           "Filter at : 'good'",
                           "LiteralIndexScan",
                           "predicate: Expression{name: at, op: MATCH, lower: (good, true), upper: (good, true), exclusions: []}");
        assertTraceHasPlan("SELECT * FROM %s ORDER BY at BM25 OF 'good' LIMIT 10",
                           "Bm25IndexScan",
                           "at BM25 OF 'good' DESC");

        // queries on vector index
        assertTraceHasPlan("SELECT * FROM %s ORDER BY v ANN OF [1.2, 3.4] LIMIT 10",
                           "AnnIndexScan",
                           "v ANN OF [1.2, 3.4] DESC");
    }

    /**
     * An index on the only partition key column is for the relations that need it, not for reading a partition.
     */
    @Test
    public void testIndexOnOnlyPartitionKeyColumnIsNotUsedToReadAPartition()
    {
        createTable("CREATE TABLE %s(k int, c int, a int, PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX k_idx ON %s(k) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX a_idx ON %s(a) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s(k, c, a) VALUES (0, 0, 0)");

        tracing.getTraces().clear();
        assertRows(execute("SELECT c FROM %s WHERE k = 0"), row(0));
        Assertions.assertThat(tracing.getTraces()).noneMatch(trace -> trace.startsWith("Query execution plan"));

        // with the index used, this would be an index query with IN on the partition key, which is rejected
        tracing.getTraces().clear();
        assertRows(execute("SELECT c FROM %s WHERE k IN (0, 1) AND c = 0 ALLOW FILTERING"), row(0));
        Assertions.assertThat(tracing.getTraces()).noneMatch(trace -> trace.startsWith("Query execution plan"));

        tracing.getTraces().clear();
        assertRows(execute("SELECT c FROM %s WHERE k = 0 OR a = 1"), row(0));
        Assertions.assertThat(tracing.getTraces())
                  .filteredOn(trace -> trace.startsWith("Query execution plan"))
                  .singleElement()
                  .asString()
                  .contains("k_idx")
                  .contains("a_idx");
    }

    @Test
    public void testMetricsTracing()
    {
        createTable("CREATE TABLE %s(k int PRIMARY KEY, a int, b text)");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s(k, a, b) VALUES (0, 0, 'hello')");
        execute("INSERT INTO %s(k, a, b) VALUES (1, 1, 'world')");
        flush();

        assertTraceHasMetrics("SELECT * FROM %s WHERE a = 0",
                              "sstablesHit: 1",
                              "segmentsHit: 1",
                              "keysFetched: 1",
                              "partitionsFetched: 1",
                              "partitionsReturned: 1",
                              "partitionTombstonesFetched: 0",
                              "rowsFetched: 1",
                              "rowsReturned: 1",
                              "rowTombstonesFetched: 0",
                              "cellsFetched: 2",
                              "cellsReturned: 2",
                              "trieSegmentsHit: 0",
                              "triePostingsSkips: 0",
                              "triePostingsDecodes: 0",
                              "bkdSegmentsHit: 1",
                              "bkdPostingListsHit: 1",
                              "bkdPostingsSkips: 0",
                              "bkdPostingsDecodes: 2",
                              "annGraphSearchLatencyNanos: 0");

        assertTraceHasMetrics("SELECT * FROM %s WHERE b = 'world'",
                              "sstablesHit: 1",
                              "segmentsHit: 1",
                              "keysFetched: 1",
                              "partitionsFetched: 1",
                              "partitionsReturned: 1",
                              "rowsFetched: 1",
                              "rowsReturned: 1",
                              "trieSegmentsHit: 1",
                              "triePostingsDecodes: 1",
                              "bkdSegmentsHit: 0");
    }

    /**
     * A query where each branch relaxes the criteria of the previous one only scans the index of the criteria they share.
     */
    @Test
    public void testRedundantDisjunctionBranchesAreNotPlanned()
    {
        createTable("CREATE TABLE %s(k int PRIMARY KEY, a int, b int, c int)");
        createIndex("CREATE CUSTOM INDEX a_idx ON %s(a) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX b_idx ON %s(b) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX c_idx ON %s(c) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s(k, a, b, c) VALUES (0, 0, 0, 0)");

        tracing.getTraces().clear();
        assertRows(execute("SELECT k FROM %s WHERE (a = 0 AND b = 0 AND c = 0) OR (a = 0 AND b = 0) OR (a = 0)"), row(0));
        Assertions.assertThat(executionPlan()).contains("a_idx").doesNotContain("Union").doesNotContain("b_idx").doesNotContain("c_idx");

        tracing.getTraces().clear();
        // single expressions, as the optimizer can remove those of a conjunction
        assertRows(execute("SELECT k FROM %s WHERE a = 0 OR b = 1 OR c = 1"), row(0));
        Assertions.assertThat(executionPlan()).contains("Union", "a_idx", "b_idx", "c_idx");

        tracing.getTraces().clear();
        // query_optimization_level 0 keeps all the branches
        assertRows(execute("SELECT k FROM %s WHERE (a = 0 AND b = 0) OR (a = 0) WITH optimizer_options = {'query_optimization_level': 0}"), row(0));
        Assertions.assertThat(executionPlan()).contains("Union", "a_idx", "b_idx");
    }

    private String executionPlan()
    {
        return tracing.getTraces().stream()
                      .filter(trace -> trace.startsWith("Query execution plan"))
                      .findFirst()
                      .orElseThrow(() -> new AssertionError("Query execution plan not found in traces"));
    }

    private void assertTraceHasMetrics(String query, String... expected)
    {
        assertTraceHas(query, "Index query took", expected);
    }

    private void assertTraceHasPlan(String query, String... expected)
    {
        assertTraceHas(query, "Query execution plan", expected);
    }

    private void assertTraceHas(String query, String expectedStart, String... expectedContents)
    {
        tracing.getTraces().clear();

        execute(query);

        for (String trace : tracing.getTraces())
        {
            if (!trace.startsWith(expectedStart))
                continue;

            for (String s : expectedContents)
            {
                Assertions.assertThat(trace).as("Trace should contain %s but found: %s", s, trace).contains(s);
            }
            return;
        }
        Assert.fail(expectedStart + " not found in traces");
    }
}
