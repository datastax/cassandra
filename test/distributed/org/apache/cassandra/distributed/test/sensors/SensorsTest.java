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

package org.apache.cassandra.distributed.test.sensors;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryHandler;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IIsolatedExecutor;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.TestCostCalculator;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tracing.TraceKeyspace;
import org.apache.cassandra.tracing.TraceStateImpl;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;
import org.assertj.core.api.Assertions;

/**
 * Verifies that request sensors ({@code READ_BYTES}, {@code WRITE_BYTES}, {@code READ_COST},
 * {@code WRITE_COST}, {@code TOTAL_COST}, {@code READ_EXECUTION_TIME}, {@code WRITE_EXECUTION_TIME})
 * are propagated via the native protocol in the CQL custom payload according to
 * {@link CassandraRelevantProperties#SENSORS_VIA_NATIVE_PROTOCOL}.
 *
 * <p>Scenarios covered include:
 * <ul>
 *   <li>Standard single-partition and range reads / writes</li>
 *   <li>Paged and unpaged multi-partition reads ({@code WHERE pk IN (...)}) with normal, reversed, and missing keys</li>
 *   <li>Multi-partition and range {@code GROUP BY} queries</li>
 *   <li>Secondary index (2I) and Storage Attached Index (SAI) reads / writes</li>
 *   <li>Counter updates and reads</li>
 *   <li>CAS / Paxos operations under v1 and v2 Paxos variants</li>
 * </ul>
 */
@RunWith(Parameterized.class)
public class SensorsTest extends TestBaseImpl
{
    // Table names — shared by setupCluster(), truncateTables(), and data()
    private static final String TBL = "tbl";
    private static final String TBL_COUNTER = "tbl_counter";
    private static final String TBL_2I = "tbl_2i";
    private static final String TBL_SAI = "tbl_sai_idx";
    private static final String TBL_COL = "tbl_col";

    // Sensor header constants per table
    private static final String WRITE_TBL = "WRITE_BYTES_REQUEST." + KEYSPACE + "." + TBL;
    private static final String WRITE_EXECUTION_TIME_TBL = "WRITE_EXECUTION_TIME_REQUEST." + KEYSPACE + "." + TBL;
    private static final String READ_TBL = "READ_BYTES_REQUEST." + KEYSPACE + "." + TBL;
    private static final String READ_EXECUTION_TIME_TBL = "READ_EXECUTION_TIME_REQUEST." + KEYSPACE + "." + TBL;
    private static final String WRITE_COUNTER = "WRITE_BYTES_REQUEST." + KEYSPACE + "." + TBL_COUNTER;
    private static final String WRITE_EXECUTION_TIME_COUNTER = "WRITE_EXECUTION_TIME_REQUEST." + KEYSPACE + "." + TBL_COUNTER;
    private static final String WRITE_2I = "WRITE_BYTES_REQUEST." + KEYSPACE + "." + TBL_2I;
    private static final String WRITE_EXECUTION_TIME_2I = "WRITE_EXECUTION_TIME_REQUEST." + KEYSPACE + "." + TBL_2I;
    private static final String READ_2I = "READ_BYTES_REQUEST." + KEYSPACE + "." + TBL_2I;
    private static final String READ_EXECUTION_TIME_2I = "READ_EXECUTION_TIME_REQUEST." + KEYSPACE + "." + TBL_2I;
    private static final String INDEX_WRITE_2I = "INDEX_WRITE_BYTES_REQUEST." + KEYSPACE + "." + TBL_2I;
    private static final String WRITE_SAI = "WRITE_BYTES_REQUEST." + KEYSPACE + "." + TBL_SAI;
    private static final String WRITE_EXECUTION_TIME_SAI = "WRITE_EXECUTION_TIME_REQUEST." + KEYSPACE + "." + TBL_SAI;
    private static final String READ_SAI = "READ_BYTES_REQUEST." + KEYSPACE + "." + TBL_SAI;
    private static final String READ_EXECUTION_TIME_SAI = "READ_EXECUTION_TIME_REQUEST." + KEYSPACE + "." + TBL_SAI;
    private static final String INDEX_WRITE_SAI = "INDEX_WRITE_BYTES_REQUEST." + KEYSPACE + "." + TBL_SAI;
    private static final String WRITE_COL = "WRITE_BYTES_REQUEST." + KEYSPACE + "." + TBL_COL;
    private static final String WRITE_EXECUTION_TIME_COL = "WRITE_EXECUTION_TIME_REQUEST." + KEYSPACE + "." + TBL_COL;
    private static final String INDEX_WRITE_COL = "INDEX_WRITE_BYTES_REQUEST." + KEYSPACE + "." + TBL_COL;
    /** Request-level cost sensors — no table suffix, keyed on {@link org.apache.cassandra.sensors.Context#from(RequestSensors)}. */
    private static final String READ_COST  = "READ_COST_REQUEST";
    private static final String WRITE_COST = "WRITE_COST_REQUEST";
    private static final String TOTAL_COST = "TOTAL_COST_REQUEST";

    /**
     * Using a combination of 2 nodes with ALL consistency level to ensure internode communication code paths are exercised in the test
     */
    private static final int NODES_COUNT = 2;
    private static final ConsistencyLevel CONSISTENCY_LEVEL = ConsistencyLevel.ALL;

    /**
     * Single shared cluster for all parameterized scenarios — avoids the metaspace exhaustion that results from
     * spinning up a new in-process dtest cluster (with its own isolated classloader) for every scenario.
     * All tables are created once in {@link #setupCluster()}; each scenario truncates them in {@link #truncateTables()}.
     */
    private static Cluster cluster;

    /**
     * Human-readable scenario name used as the JUnit test display name.
     */
    @Parameterized.Parameter(0)
    public String scenarioName;

    /**
     * Queries to be executed to prepare the table, for example insert some data before read to populate read sensors.
     * Will be run before the {@link #testQuery}.
     */
    @Parameterized.Parameter(1)
    public String[] prepQueries;

    /**
     * Query to be executed to test the sensors, will be run after the {@link #prepQueries}.
     */
    @Parameterized.Parameter(2)
    public String testQuery;

    /**
     * Expected headers in the custom payload for the test queries.
     */
    @Parameterized.Parameter(3)
    public String[] expectedHeaders;

    /**
     * When {@code true}, the query is executed with a page size, which always takes the paging
     * path ({@code execute(Pager,...)}). When {@code false}, no page size is supplied
     * ({@link PageSize#NONE}), causing {@code canSkipPaging} to return {@code true} and routing
     * execution through the distributed non-paging path ({@code execute(ReadQuery,...)}).
     */
    @Parameterized.Parameter(4)
    public boolean paging;

    /**
     * When non-{@code null}, the query is executed with this serial consistency level ({@code SERIAL} or
     * {@code LOCAL_SERIAL}) rather than {@link #CONSISTENCY_LEVEL}, routing through {@code StorageProxy.readWithPaxos}.
     */
    @Parameterized.Parameter(5)
    public ConsistencyLevel serialConsistency;

    /**
     * Paxos variant to activate on all cluster nodes before executing the test query.
     * {@link Config.PaxosVariant#v1} runs the legacy verb handlers; {@link Config.PaxosVariant#v2}
     * runs the new CAS v2 handlers. Only meaningful for CAS and SERIAL-read scenarios.
     */
    @Parameterized.Parameter(6)
    public Config.PaxosVariant paxosVariant;

    /**
     * Optional custom validator to verify specific payload values (e.g. exact byte/cost accumulation)
     * beyond standard header presence checks.
     */
    @Parameterized.Parameter(7)
    public Consumer<Map<String, ByteBuffer>> customPayloadValidator;

    /**
     * Encapsulates scenario definitions. Fields match {@link SensorsTest} {@link Parameterized.Parameter}
     * field names and are accessed reflectively by {@link #toArray()}.
     */
    @SuppressWarnings("unused")
    public static class Scenario
    {
        private final String scenarioName;
        private final String[] prepQueries;
        private final String testQuery;
        private final String[] expectedHeaders;
        private final boolean paging;
        private final ConsistencyLevel serialConsistency;
        private final Config.PaxosVariant paxosVariant;
        private final Consumer<Map<String, ByteBuffer>> customPayloadValidator;

        public Scenario(String scenarioName, String[] prepQueries, String testQuery, String[] expectedHeaders,
                        boolean paging, ConsistencyLevel serialConsistency, Config.PaxosVariant paxosVariant)
        {
            this(scenarioName, prepQueries, testQuery, expectedHeaders, paging, serialConsistency, paxosVariant, null);
        }

        public Scenario(String scenarioName, String[] prepQueries, String testQuery, String[] expectedHeaders,
                        boolean paging, ConsistencyLevel serialConsistency, Config.PaxosVariant paxosVariant,
                        Consumer<Map<String, ByteBuffer>> customPayloadValidator)
        {
            this.scenarioName = scenarioName;
            this.prepQueries = prepQueries;
            this.testQuery = testQuery;
            this.expectedHeaders = expectedHeaders;
            this.paging = paging;
            this.serialConsistency = serialConsistency;
            this.paxosVariant = paxosVariant;
            this.customPayloadValidator = customPayloadValidator;
        }

        public Object[] toArray()
        {
            List<Field> paramFields = Arrays.stream(SensorsTest.class.getDeclaredFields())
                    .filter(f -> f.isAnnotationPresent(Parameterized.Parameter.class))
                    .sorted(Comparator.comparingInt(f -> f.getAnnotation(Parameterized.Parameter.class).value()))
                    .collect(Collectors.toList());

            Object[] params = new Object[paramFields.size()];
            for (Field testClassField : paramFields)
            {
                int index = testClassField.getAnnotation(Parameterized.Parameter.class).value();
                try
                {
                    Field scenarioField = Scenario.class.getDeclaredField(testClassField.getName());
                    scenarioField.setAccessible(true);
                    params[index] = scenarioField.get(this);
                }
                catch (NoSuchFieldException | IllegalAccessException e)
                {
                    throw new RuntimeException("Failed to map parameter field: " + testClassField.getName(), e);
                }
            }
            return params;
        }
    }

    @BeforeClass
    public static void setupCluster() throws IOException
    {
        CassandraRelevantProperties.SENSORS_FACTORY.setString(ActiveSensorsFactory.class.getName());
        CassandraRelevantProperties.SENSORS_COST_CALCULATOR.setString(TestCostCalculator.class.getName());

        cluster = init(Cluster.build(NODES_COUNT).start());

        // Create all table variants upfront so the cluster is reused across every parameterized scenario.
        // Each scenario truncates the relevant tables in @Before rather than recreating the cluster.
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + TBL + " (pk int PRIMARY KEY, v1 text)"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + TBL_COUNTER + " (pk int PRIMARY KEY, total counter)"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + TBL_2I + " (pk int PRIMARY KEY, v1 text)"));
        cluster.schemaChange(withKeyspace("CREATE INDEX ON %s." + TBL_2I + " (v1)"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + TBL_SAI + " (pk int PRIMARY KEY, v1 text)"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s." + TBL_SAI + " (v1) USING '" + StorageAttachedIndex.class.getName() + "'"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + TBL_COL + " (pk int PRIMARY KEY, tags set<text>)"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s." + TBL_COL + " (tags) USING '" + StorageAttachedIndex.class.getName() + "'"));
    }

    @AfterClass
    public static void teardownCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Before
    public void truncateTables()
    {
        cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s." + TBL), ConsistencyLevel.ALL);
        cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s." + TBL_COUNTER), ConsistencyLevel.ALL);
        cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s." + TBL_2I), ConsistencyLevel.ALL);
        cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s." + TBL_SAI), ConsistencyLevel.ALL);
        cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s." + TBL_COL), ConsistencyLevel.ALL);
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        List<Scenario> result = new ArrayList<>();
        result.addAll(baselineScenarios());
        result.addAll(secondaryIndexScenarios());
        result.addAll(saiScalarScenarios());
        result.addAll(saiCollectionScenarios());
        result.addAll(conditionalBatchScenarios());
        return result.stream().map(Scenario::toArray).collect(Collectors.toList());
    }

    /**
     * Baseline scenarios: non-indexed writes, reads and CAS on {@value TBL} and {@value TBL_COUNTER}.
     */
    private static List<Scenario> baselineScenarios()
    {
        String[] noPrep = new String[0];
        String write = withKeyspace("INSERT INTO %s." + TBL + "(pk, v1) VALUES (1, 'read me')");
        String counter = withKeyspace("UPDATE %s." + TBL_COUNTER + " SET total = total + 1 WHERE pk = 1");
        String read = withKeyspace("SELECT * FROM %s." + TBL + " WHERE pk=1");
        String range = withKeyspace("SELECT * FROM %s." + TBL);
        String inRead = withKeyspace("SELECT * FROM %s." + TBL + " WHERE pk IN (1, 2, 3)");
        String inReadReversed = withKeyspace("SELECT * FROM %s." + TBL + " WHERE pk IN (3, 2, 1)");
        String inReadMissingKey = withKeyspace("SELECT * FROM %s." + TBL + " WHERE pk IN (1, 999, 3)");
        String inReadLimit = withKeyspace("SELECT * FROM %s." + TBL + " WHERE pk IN (1, 2, 3) LIMIT 2");
        String inReadGroupBy = withKeyspace("SELECT pk, count(*) FROM %s." + TBL + " WHERE pk IN (1, 2, 3) GROUP BY pk");
        String rangeGroupBy = withKeyspace("SELECT pk, count(*) FROM %s." + TBL + " GROUP BY pk");
        String write2 = withKeyspace("INSERT INTO %s." + TBL + "(pk, v1) VALUES (2, 'read me 2')");
        String write3 = withKeyspace("INSERT INTO %s." + TBL + "(pk, v1) VALUES (3, 'read me 3')");
        String[] multiPrep = new String[]{ write, write2, write3 };
        String cas = withKeyspace("UPDATE %s." + TBL + " SET v1 = 'cas update' WHERE pk = 1 IF v1 = 'read me'");
        String loggedBatch = String.format("BEGIN BATCH\n" +
                                           "INSERT INTO %s." + TBL + "(pk, v1) VALUES (2, 'read me 2');\n" +
                                           "INSERT INTO %s." + TBL + "(pk, v1) VALUES (3, 'read me 3');\n" +
                                           "APPLY BATCH;", KEYSPACE, KEYSPACE);
        String unloggedBatch = String.format("BEGIN UNLOGGED BATCH\n" +
                                             "INSERT INTO %s." + TBL + "(pk, v1) VALUES (4, 'read me 2');\n" +
                                             "INSERT INTO %s." + TBL + "(pk, v1) VALUES (4, 'read me 3');\n" +
                                             "APPLY BATCH;", KEYSPACE, KEYSPACE);

        List<Scenario> result = new ArrayList<>();
        result.add(new Scenario("tbl: insert", noPrep, write, new String[]{ WRITE_TBL, WRITE_EXECUTION_TIME_TBL, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl_counter: counter update", noPrep, counter, new String[]{ WRITE_COUNTER, WRITE_EXECUTION_TIME_COUNTER, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: point read (paging)", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: point read (no paging)", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, false, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: multi-partition read (paging)", multiPrep, inRead, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1, multiPartitionValidator(TBL, READ_TBL, 1, 2, 3)));
        result.add(new Scenario("tbl: multi-partition read (no paging)", multiPrep, inRead, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, false, null, Config.PaxosVariant.v1, multiPartitionValidator(TBL, READ_TBL, 1, 2, 3)));
        result.add(new Scenario("tbl: multi-partition read reversed (paging)", multiPrep, inReadReversed, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1, multiPartitionValidator(TBL, READ_TBL, 1, 2, 3)));
        result.add(new Scenario("tbl: multi-partition read missing key (paging)", multiPrep, inReadMissingKey, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1, multiPartitionValidator(TBL, READ_TBL, 1, 999, 3)));
        result.add(new Scenario("tbl: multi-partition read with limit (paging)", multiPrep, inReadLimit, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: multi-partition GROUP BY (paging)", multiPrep, inReadGroupBy, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1, multiPartitionValidator(TBL, READ_TBL, 1, 2, 3)));
        result.add(new Scenario("tbl: range GROUP BY (paging)", multiPrep, rangeGroupBy, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1, multiPartitionValidator(TBL, READ_TBL, 1, 2, 3)));
        // CAS is a write operation; READ_EXECUTION_TIME is always emitted (Paxos precondition read
        // always executes). READ_BYTES is only emitted when user-table rows are returned — with noPrep
        // the table is empty so READ_BYTES = 0 and is skipped by SensorsCustomParams.
        result.add(new Scenario("tbl: CAS update [v1]", noPrep, cas, new String[]{ WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_EXECUTION_TIME_TBL, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: CAS update [v2]", noPrep, cas, new String[]{ WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_EXECUTION_TIME_TBL, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        result.add(new Scenario("tbl: logged batch insert", noPrep, loggedBatch, new String[]{ WRITE_TBL, WRITE_EXECUTION_TIME_TBL, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: unlogged batch insert", noPrep, unloggedBatch, new String[]{ WRITE_TBL, WRITE_EXECUTION_TIME_TBL, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: range read (paging)", new String[]{ write }, range, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: range read (no paging)", new String[]{ write }, range, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, READ_COST, TOTAL_COST }, false, null, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: SERIAL read [v1]", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_COST, WRITE_COST, TOTAL_COST }, false, ConsistencyLevel.SERIAL, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: SERIAL read (paging) [v1]", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_COST, WRITE_COST, TOTAL_COST }, true, ConsistencyLevel.SERIAL, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: SERIAL read [v2]", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_COST, WRITE_COST, TOTAL_COST }, false, ConsistencyLevel.SERIAL, Config.PaxosVariant.v2));
        result.add(new Scenario("tbl: SERIAL read (paging) [v2]", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_COST, WRITE_COST, TOTAL_COST }, true, ConsistencyLevel.SERIAL, Config.PaxosVariant.v2));
        result.add(new Scenario("tbl: LOCAL_SERIAL read [v1]", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_COST, WRITE_COST, TOTAL_COST }, false, ConsistencyLevel.LOCAL_SERIAL, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: LOCAL_SERIAL read (paging) [v1]", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_COST, WRITE_COST, TOTAL_COST }, true, ConsistencyLevel.LOCAL_SERIAL, Config.PaxosVariant.v1));
        result.add(new Scenario("tbl: LOCAL_SERIAL read [v2]", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_COST, WRITE_COST, TOTAL_COST }, false, ConsistencyLevel.LOCAL_SERIAL, Config.PaxosVariant.v2));
        result.add(new Scenario("tbl: LOCAL_SERIAL read (paging) [v2]", new String[]{ write }, read, new String[]{ READ_TBL, READ_EXECUTION_TIME_TBL, WRITE_TBL, WRITE_EXECUTION_TIME_TBL, READ_COST, WRITE_COST, TOTAL_COST }, true, ConsistencyLevel.LOCAL_SERIAL, Config.PaxosVariant.v2));
        return result;
    }

    /**
     * Secondary index (2i) scenarios on {@value TBL_2I}: inserts (insertRow path), updates (updateRow path),
     * CAS (insert via IF NOT EXISTS / update via IF condition), and multi-table batches mixing
     * {@value TBL_2I} and {@value TBL_SAI} (exercises the per-table sensor loop for two distinct tables).
     */
    private static List<Scenario> secondaryIndexScenarios()
    {
        String[] noPrep = new String[0];
        String write = withKeyspace("INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (1, '2i read me')");
        String writeUpdate = withKeyspace("INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (1, '2i updated')");
        String cas = withKeyspace("UPDATE %s." + TBL_2I + " SET v1 = '2i cas update' WHERE pk = 1 IF v1 = '2i read me'");
        String casInsert = withKeyspace("INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (5, '2i cas insert') IF NOT EXISTS");
        // single-table batches (same table, multiple rows)
        String loggedBatch = String.format("BEGIN BATCH\n" +
                                           "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (2, '2i read me 2');\n" +
                                           "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (3, '2i read me 3');\n" +
                                           "APPLY BATCH;", KEYSPACE, KEYSPACE);
        String unloggedBatch = String.format("BEGIN UNLOGGED BATCH\n" +
                                             "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (4, '2i read me 2');\n" +
                                             "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (4, '2i read me 3');\n" +
                                             "APPLY BATCH;", KEYSPACE, KEYSPACE);
        String loggedBatchUpdate = String.format("BEGIN BATCH\n" +
                                                 "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (2, '2i updated 2');\n" +
                                                 "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (3, '2i updated 3');\n" +
                                                 "APPLY BATCH;", KEYSPACE, KEYSPACE);
        String unloggedBatchUpdate = String.format("BEGIN UNLOGGED BATCH\n" +
                                                   "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (4, '2i updated 2');\n" +
                                                   "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (4, '2i updated 3');\n" +
                                                   "APPLY BATCH;", KEYSPACE, KEYSPACE);
        // multi-table batches: tbl_2i + tbl_sai in the same batch — sensors must appear for both tables
        String multiTableLoggedBatch = String.format("BEGIN BATCH\n" +
                                                     "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (20, 'mt 2i a');\n" +
                                                     "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (21, 'mt 2i b');\n" +
                                                     "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (20, 'mt sai a');\n" +
                                                     "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (21, 'mt sai b');\n" +
                                                     "APPLY BATCH;", KEYSPACE, KEYSPACE, KEYSPACE, KEYSPACE);
        String multiTableUnloggedBatch = String.format("BEGIN UNLOGGED BATCH\n" +
                                                       "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (22, 'mt 2i a');\n" +
                                                       "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (23, 'mt 2i b');\n" +
                                                       "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (22, 'mt sai a');\n" +
                                                       "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (23, 'mt sai b');\n" +
                                                       "APPLY BATCH;", KEYSPACE, KEYSPACE, KEYSPACE, KEYSPACE);

        List<Scenario> result = new ArrayList<>();
        result.add(new Scenario("2i: insert (insertRow path)", noPrep, write, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i: logged batch insert", noPrep, loggedBatch, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i: unlogged batch insert", noPrep, unloggedBatch, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i: update (updateRow path)", new String[]{ write }, writeUpdate, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i: logged batch update", new String[]{ loggedBatch }, loggedBatchUpdate, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i: unlogged batch update", new String[]{ unloggedBatch }, unloggedBatchUpdate, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        // CAS is a write operation; READ_EXECUTION_TIME is always emitted (Paxos precondition read
        // always executes). READ_BYTES is only emitted when user-table rows are returned — IF NOT EXISTS
        // with noPrep: empty table → READ_BYTES = 0, skipped. IF condition: prep row exists →
        // READ_BYTES > 0, also emitted.
        result.add(new Scenario("2i: CAS IF NOT EXISTS (insertRow path) [v1]", noPrep, casInsert, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i: CAS IF NOT EXISTS (insertRow path) [v2]", noPrep, casInsert, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        result.add(new Scenario("2i: CAS IF condition (updateRow path) [v1]", new String[]{ write }, cas, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, READ_COST, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i: CAS IF condition (updateRow path) [v2]", new String[]{ write }, cas, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, READ_COST, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        result.add(new Scenario("2i+sai: multi-table logged batch", noPrep, multiTableLoggedBatch, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_SAI, WRITE_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i+sai: multi-table unlogged batch", noPrep, multiTableUnloggedBatch, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_SAI, WRITE_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        return result;
    }

    /**
     * SAI scenarios on a scalar column ({@value TBL_SAI}): inserts (insertRow path), updates (updateRow path),
     * and CAS (insert via IF NOT EXISTS / update via IF condition).
     * The update path exercises {@code TrieMemtableIndex.update(ByteBuffer, ByteBuffer)}.
     */
    private static List<Scenario> saiScalarScenarios()
    {
        String[] noPrep = new String[0];
        String write = withKeyspace("INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (1, 'sai read me')");
        String writeUpdate = withKeyspace("INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (1, 'sai updated')");
        String cas = withKeyspace("UPDATE %s." + TBL_SAI + " SET v1 = 'sai cas update' WHERE pk = 1 IF v1 = 'sai read me'");
        String casInsert = withKeyspace("INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (5, 'sai cas insert') IF NOT EXISTS");
        String loggedBatch = String.format("BEGIN BATCH\n" +
                                           "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (2, 'sai read me 2');\n" +
                                           "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (3, 'sai read me 3');\n" +
                                           "APPLY BATCH;", KEYSPACE, KEYSPACE);
        String unloggedBatch = String.format("BEGIN UNLOGGED BATCH\n" +
                                             "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (4, 'sai read me 2');\n" +
                                             "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (4, 'sai read me 3');\n" +
                                             "APPLY BATCH;", KEYSPACE, KEYSPACE);
        String loggedBatchUpdate = String.format("BEGIN BATCH\n" +
                                                 "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (2, 'sai updated 2');\n" +
                                                 "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (3, 'sai updated 3');\n" +
                                                 "APPLY BATCH;", KEYSPACE, KEYSPACE);
        String unloggedBatchUpdate = String.format("BEGIN UNLOGGED BATCH\n" +
                                                   "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (4, 'sai updated 2');\n" +
                                                   "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (4, 'sai updated 3');\n" +
                                                   "APPLY BATCH;", KEYSPACE, KEYSPACE);

        List<Scenario> result = new ArrayList<>();
        result.add(new Scenario("sai: insert (insertRow path)", noPrep, write, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai: logged batch insert", noPrep, loggedBatch, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai: unlogged batch insert", noPrep, unloggedBatch, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai: update (updateRow path)", new String[]{ write }, writeUpdate, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai: logged batch update", new String[]{ loggedBatch }, loggedBatchUpdate, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai: unlogged batch update", new String[]{ unloggedBatch }, unloggedBatchUpdate, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        // CAS is a write operation; READ_EXECUTION_TIME is always emitted (Paxos precondition read
        // always executes). READ_BYTES is only emitted when user-table rows are returned — IF NOT EXISTS
        // with noPrep: empty table → READ_BYTES = 0, skipped. IF condition: prep row exists →
        // READ_BYTES > 0, also emitted.
        result.add(new Scenario("sai: CAS IF NOT EXISTS (insertRow path) [v1]", noPrep, casInsert, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai: CAS IF NOT EXISTS (insertRow path) [v2]", noPrep, casInsert, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        result.add(new Scenario("sai: CAS IF condition (updateRow path) [v1]", new String[]{ write }, cas, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, READ_COST, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai: CAS IF condition (updateRow path) [v2]", new String[]{ write }, cas, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, READ_COST, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        return result;
    }

    /**
     * SAI scenarios on a non-frozen collection column ({@value TBL_COL}): inserts and updates.
     * The update path exercises {@code TrieMemtableIndex.update(Iterator, Iterator)}.
     */
    private static List<Scenario> saiCollectionScenarios()
    {
        String collectionWrite = withKeyspace("INSERT INTO %s." + TBL_COL + "(pk, tags) VALUES (1, {'a', 'b'})");
        String collectionUpdate = withKeyspace("INSERT INTO %s." + TBL_COL + "(pk, tags) VALUES (1, {'c', 'd'})");

        List<Scenario> result = new ArrayList<>();
        result.add(new Scenario("sai collection: insert", new String[0], collectionWrite, new String[]{ WRITE_COL, WRITE_EXECUTION_TIME_COL, INDEX_WRITE_COL, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai collection: update", new String[]{ collectionWrite }, collectionUpdate, new String[]{ WRITE_COL, WRITE_EXECUTION_TIME_COL, INDEX_WRITE_COL, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        return result;
    }

    /**
     * Conditional batch scenarios: BEGIN BATCH statements with IF conditions, routed through
     * {@code BatchStatement.executeWithConditions}. These exercise the {@code ResultMessage.Rows}
     * return path, which must also carry WRITE_COST sensors.
     * <p>
     * Cassandra requires all statements in a conditional batch to target the same partition key and table.
     * Multi-statement scenarios below use multiple statements on the same partition to exercise the
     * repeated-same-TableMetadata path through {@code .distinct()} in the sensor loop.
     */
    private static List<Scenario> conditionalBatchScenarios()
    {
        String[] noPrep = new String[0];

        // 2i: single conditional statement — IF NOT EXISTS (insert path)
        String prep2i = withKeyspace("INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (1, '2i read me')");
        String conditionalBatch2iInsert = String.format("BEGIN BATCH\n" +
                                                        "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (10, '2i cond batch insert') IF NOT EXISTS;\n" +
                                                        "APPLY BATCH;", KEYSPACE);
        // 2i: single conditional statement — IF condition (update path)
        String conditionalBatch2iUpdate = String.format("BEGIN BATCH\n" +
                                                        "UPDATE %s." + TBL_2I + " SET v1 = '2i cond batch update' WHERE pk = 1 IF v1 = '2i read me';\n" +
                                                        "APPLY BATCH;", KEYSPACE);
        // 2i: multiple statements on the same partition — conditional insert + unconditional insert on pk=10,
        // exercises the duplicate-TableMetadata path (same metadata object appears twice in statements list)
        String conditionalBatch2iMultiStmt = String.format("BEGIN BATCH\n" +
                                                           "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (10, '2i multi a') IF NOT EXISTS;\n" +
                                                           "INSERT INTO %s." + TBL_2I + "(pk, v1) VALUES (10, '2i multi b');\n" +
                                                           "APPLY BATCH;", KEYSPACE, KEYSPACE);

        // SAI: single conditional statement — IF NOT EXISTS (insert path)
        String prepSai = withKeyspace("INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (1, 'sai read me')");
        String conditionalBatchSaiInsert = String.format("BEGIN BATCH\n" +
                                                         "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (10, 'sai cond batch insert') IF NOT EXISTS;\n" +
                                                         "APPLY BATCH;", KEYSPACE);
        // SAI: single conditional statement — IF condition (update path)
        String conditionalBatchSaiUpdate = String.format("BEGIN BATCH\n" +
                                                         "UPDATE %s." + TBL_SAI + " SET v1 = 'sai cond batch update' WHERE pk = 1 IF v1 = 'sai read me';\n" +
                                                         "APPLY BATCH;", KEYSPACE);
        // SAI: multiple statements on the same partition — conditional insert + unconditional insert on pk=10,
        // exercises the duplicate-TableMetadata path (same metadata object appears twice in statements list)
        String conditionalBatchSaiMultiStmt = String.format("BEGIN BATCH\n" +
                                                            "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (10, 'sai multi a') IF NOT EXISTS;\n" +
                                                            "INSERT INTO %s." + TBL_SAI + "(pk, v1) VALUES (10, 'sai multi b');\n" +
                                                            "APPLY BATCH;", KEYSPACE, KEYSPACE);

        List<Scenario> result = new ArrayList<>();
        // Conditional batches route through StorageProxy.cas(); READ_EXECUTION_TIME is always emitted
        // (Paxos precondition read always executes). READ_BYTES is only emitted when user-table rows
        // are returned — IF NOT EXISTS / multi-stmt with noPrep: empty table → READ_BYTES = 0, skipped.
        // IF condition: prep row exists → READ_BYTES > 0, also emitted.
        result.add(new Scenario("2i cond batch: IF NOT EXISTS (insertRow) [v1]", noPrep, conditionalBatch2iInsert, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i cond batch: IF NOT EXISTS (insertRow) [v2]", noPrep, conditionalBatch2iInsert, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        result.add(new Scenario("2i cond batch: IF condition (updateRow) [v1]", new String[]{ prep2i }, conditionalBatch2iUpdate, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, READ_COST, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i cond batch: IF condition (updateRow) [v2]", new String[]{ prep2i }, conditionalBatch2iUpdate, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, READ_COST, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        result.add(new Scenario("2i cond batch: multi-stmt same partition [v1]", noPrep, conditionalBatch2iMultiStmt, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("2i cond batch: multi-stmt same partition [v2]", noPrep, conditionalBatch2iMultiStmt, new String[]{ WRITE_2I, WRITE_EXECUTION_TIME_2I, READ_EXECUTION_TIME_2I, INDEX_WRITE_2I, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        result.add(new Scenario("sai cond batch: IF NOT EXISTS (insertRow) [v1]", noPrep, conditionalBatchSaiInsert, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai cond batch: IF NOT EXISTS (insertRow) [v2]", noPrep, conditionalBatchSaiInsert, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        result.add(new Scenario("sai cond batch: IF condition (updateRow) [v1]", new String[]{ prepSai }, conditionalBatchSaiUpdate, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, READ_COST, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai cond batch: IF condition (updateRow) [v2]", new String[]{ prepSai }, conditionalBatchSaiUpdate, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, READ_COST, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        result.add(new Scenario("sai cond batch: multi-stmt same partition [v1]", noPrep, conditionalBatchSaiMultiStmt, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v1));
        result.add(new Scenario("sai cond batch: multi-stmt same partition [v2]", noPrep, conditionalBatchSaiMultiStmt, new String[]{ WRITE_SAI, WRITE_EXECUTION_TIME_SAI, READ_EXECUTION_TIME_SAI, INDEX_WRITE_SAI, WRITE_COST, TOTAL_COST }, true, null, Config.PaxosVariant.v2));
        return result;
    }

    private static Consumer<Map<String, ByteBuffer>> multiPartitionValidator(String table, String readHeader, int... pks)
    {
        return customPayload -> {
            double inBytes = ByteBufferUtil.toDouble(customPayload.get(readHeader));
            double inCost = ByteBufferUtil.toDouble(customPayload.get(TOTAL_COST));

            double expectedSum = 0;
            for (int pk : pks)
            {
                AtomicReference<Map<String, ByteBuffer>> singlePayload = new AtomicReference<>();
                cluster.get(1).acceptsOnInstance((IIsolatedExecutor.SerializableConsumer<AtomicReference<Map<String, ByteBuffer>>>) ref -> {
                    CassandraRelevantProperties.SENSORS_VIA_NATIVE_PROTOCOL.setBoolean(true);
                    ResultMessage<?> res = executeWithResult(withKeyspace("SELECT * FROM %s." + table + " WHERE pk = " + pk));
                    ref.set(res.getCustomPayload());
                }).accept(singlePayload);
                if (singlePayload.get() != null && singlePayload.get().containsKey(readHeader))
                    expectedSum += ByteBufferUtil.toDouble(singlePayload.get().get(readHeader));
            }

            Assertions.assertThat(inBytes)
                      .describedAs("Multi-partition read READ_BYTES must equal the sum of queried partitions")
                      .isEqualTo(expectedSum);
            Assertions.assertThat(inCost)
                      .describedAs("Multi-partition read TOTAL_COST must equal the sum of queried partitions")
                      .isEqualTo(expectedSum);
        };
    }

    @Test
    public void testSensorsInCQLResponseEnabled() throws Throwable
    {
        Map<String, ByteBuffer> customPayload = executeTest(true);
        for (String header : expectedHeaders)
        {
            double requestBytes = getBytesForHeader(customPayload, header);
            Assertions.assertThat(requestBytes).isGreaterThan(0D);
        }

        // The CQL custom payload contains only _REQUEST keys (addSensorToCQLResponse writes no
        // _GLOBAL counterpart). Assert the key set is exactly expectedHeaders — no more, no less.
        Assertions.assertThat(customPayload.keySet())
                  .describedAs("Custom payload must contain exactly the expected sensor headers — " +
                               "unexpected headers indicate a production code path emits a sensor " +
                               "not covered by expectedHeaders")
                  .containsExactlyInAnyOrderElementsOf(Arrays.asList(expectedHeaders));

        if (customPayloadValidator != null)
            customPayloadValidator.accept(customPayload);
    }

    @Test
    public void testSensorsInCQLResponseDisabled() throws Throwable
    {
        Map<String, ByteBuffer> customPayload = executeTest(false);
        // customPayload will be null if it has no headers. However, non-sensor headers could've been added. So here we check for nullability or non-existence of sensor headers
        if (customPayload != null)
        {
            for (String header : expectedHeaders)
            {
                Assertions.assertThat(customPayload).doesNotContainKey(header);
            }
        } // else do nothing as null customPayload means no sensors were added
    }

    /**
     * Execute the test with the given {@code propagateViaNativeProtocol} flag and return the custom payload.
     * Routes through {@link #executeWithResultNoPaging} when {@link #paging} is {@code false},
     * otherwise through {@link #executeWithResult}.
     */
    private Map<String, ByteBuffer> executeTest(boolean propagateViaNativeProtocol) throws Throwable
    {
        AtomicReference<Map<String, ByteBuffer>> customPayload = new AtomicReference<>();
        for (String prepQuery : this.prepQueries)
            cluster.coordinator(1).execute(prepQuery, ConsistencyLevel.ALL);
        // work around serializability of @Parameterized.Parameter by providing a locally scoped variable
        String query = this.testQuery;
        boolean paging = this.paging;
        // The cluster is shared across scenarios, so SENSORS_VIA_NATIVE_PROTOCOL must be set inside the node's
        // classloader via runOnInstance rather than on the outer test JVM — the node won't see outer JVM property changes.
        // Any methods used inside the runOnInstance() block should be static, otherwise java.io.NotSerializableException will be thrown
        // Passed as a String: the node runs in an isolated classloader, so the dtest-api enum is converted by name there.
        String serialCL = this.serialConsistency == null ? null : this.serialConsistency.name();
        // Switch the paxos variant on all nodes before executing the test query. The variant is restored to v1
        // after each scenario so that non-CAS scenarios in the shared cluster are not affected.
        Config.PaxosVariant variant = this.paxosVariant;
        if (variant != null && variant != Config.PaxosVariant.v1)
            cluster.forEach(i -> i.runOnInstance(() -> Paxos.setPaxosVariant(variant)));
        try
        {
        cluster.get(1).acceptsOnInstance(
               (IIsolatedExecutor.SerializableConsumer<AtomicReference<Map<String, ByteBuffer>>>)
               (reference) -> {
                   CassandraRelevantProperties.SENSORS_VIA_NATIVE_PROTOCOL.setBoolean(propagateViaNativeProtocol);
                   ResultMessage<?> result = serialCL != null ? executeWithResultSerial(query, serialCL, paging)
                                                              : paging ? executeWithResult(query)
                                                                       : executeWithResultNoPaging(query);
                   reference.set(result.getCustomPayload());
               })
               .accept(customPayload);
        }
        finally
        {
            // Always restore v1 so the shared cluster is not left in v2 mode for subsequent scenarios.
            if (variant != null && variant != Config.PaxosVariant.v1)
                cluster.forEach(i -> i.runOnInstance(() -> Paxos.setPaxosVariant(Config.PaxosVariant.v1)));
        }
        return customPayload.get();
    }

    private double getBytesForHeader(Map<String, ByteBuffer> customPayload, String expectedHeader)
    {
        Assertions.assertThat(customPayload).describedAs("Expected header %s not found in custom payload", expectedHeader).containsKey(expectedHeader);
        return ByteBufferUtil.toDouble(customPayload.get(expectedHeader));
    }

    /**
     * TODO: update SimpleQueryResult in the dtest-api project to expose custom payload and use Coordinator##executeWithResult instead
     */
    private static ResultMessage<?> executeWithResult(String query)
    {
        return executeWithResult(query, PageSize.inRows(512));
    }

    /**
     * Like {@link #executeWithResult(String)} but passes {@link PageSize#NONE} so that
     * {@code canSkipPaging} returns {@code true} and the distributed non-paging path
     * ({@code execute(ReadQuery,...)}) is taken instead of the paging path.
     */
    private static ResultMessage<?> executeWithResultNoPaging(String query)
    {
        return executeWithResult(query, PageSize.NONE);
    }

    private static ResultMessage<?> executeWithResult(String query, PageSize pageSize)
    {
        QueryHandler.Prepared prepared = QueryProcessor.prepareInternal(query);
        ConsistencyLevel consistencyLevel = ConsistencyLevel.valueOf(CONSISTENCY_LEVEL.name());
        org.apache.cassandra.db.ConsistencyLevel cl = org.apache.cassandra.db.ConsistencyLevel.fromCode(consistencyLevel.ordinal());
        QueryOptions initialOptions = QueryOptions.create(cl,
                                                          null,
                                                          false,
                                                          pageSize,
                                                          null,
                                                          null,
                                                          ProtocolVersion.CURRENT,
                                                          prepared.keyspace);
        return prepared.statement.execute(QueryProcessor.internalQueryState(), initialOptions, Dispatcher.RequestTime.forImmediateExecution());
    }

    /**
     * Executes a query with the given serial consistency level ({@code SERIAL} or {@code LOCAL_SERIAL}), routing
     * through {@code StorageProxy.readWithPaxos}. Uses a page size of 512 rows when {@code paging} is {@code true}
     * (taking the paging path), otherwise {@link PageSize#NONE} (taking the non-paging path).
     */
    private static ResultMessage<?> executeWithResultSerial(String query, String serialConsistencyLevel, boolean paging)
    {
        QueryHandler.Prepared prepared = QueryProcessor.prepareInternal(query);
        QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.valueOf(serialConsistencyLevel),
                                                   null, false, paging ? PageSize.inRows(512) : PageSize.NONE, null, null,
                                                   ProtocolVersion.CURRENT, prepared.keyspace);
        return prepared.statement.execute(QueryProcessor.internalQueryState(), options, Dispatcher.RequestTime.forImmediateExecution());
    }

    /**
     * Verifies that enabling tracing on a CQL INSERT does not inflate the user table's {@code WRITE_COST_REQUEST}
     * sensor in the response custom payload.
     *
     * <p>Trace writes are submitted to {@code Stage.TRACING} with an isolated {@link org.apache.cassandra.sensors.RequestSensors}
     * instance. The {@code StorageProxy.mutate()} call on that thread creates its own {@code system_traces} sensor set
     * and never touches the user table's sensor set on the coordinator thread. Therefore the sensor payload for a traced
     * INSERT must be byte-for-byte identical to that of an untraced INSERT against the same table.
     */
    @Test
    public void testTraceWriteDoesNotInflateSensors() throws Throwable
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE IF NOT EXISTS %s.tbl_trace_isolation (pk int PRIMARY KEY, v1 text)"));

        String insert = withKeyspace("INSERT INTO %s.tbl_trace_isolation (pk, v1) VALUES (1, 'hello')");
        String expectedHeader = "WRITE_COST_REQUEST";

        // Untraced INSERT — baseline WRITE_COST for the user table.
        AtomicReference<Map<String, ByteBuffer>> refNoTrace = new AtomicReference<>();
        cluster.get(1).acceptsOnInstance(
               (IIsolatedExecutor.SerializableConsumer<AtomicReference<Map<String, ByteBuffer>>>)
               (reference) -> {
                   CassandraRelevantProperties.SENSORS_VIA_NATIVE_PROTOCOL.setBoolean(true);
                   reference.set(executeWithResult(insert).getCustomPayload());
               })
               .accept(refNoTrace);
        Map<String, ByteBuffer> payloadNoTrace = refNoTrace.get();
        Assertions.assertThat(payloadNoTrace)
                  .describedAs("Untraced INSERT must carry sensor payload")
                  .isNotNull()
                  .containsKey(expectedHeader);
        double wmuNoTrace = ByteBufferUtil.toDouble(payloadNoTrace.get(expectedHeader));
        Assertions.assertThat(wmuNoTrace)
                  .describedAs("Untraced INSERT WRITE_COST must be > 0")
                  .isGreaterThan(0D);

        // Traced INSERT — Tracing.instance.newSession() is called inside the node's classloader so the
        // TRACING thread-local is set correctly on the node side. The trace writes to system_traces must
        // not appear in the user table's sensor payload.
        // Use Object[] to carry both the custom payload map and the session UUID out of the node's
        // isolated classloader in a single acceptsOnInstance call. Two-element array: [0] = payload
        // map, [1] = session UUID. AtomicReference set inside the lambda only updates the node-side
        // copy, so we use the consumer argument itself to ferry data back to the outer JVM.
        Object[] tracedResult = new Object[2];
        cluster.get(1).acceptsOnInstance(
               (IIsolatedExecutor.SerializableConsumer<Object[]>)
               (result) -> {
                   CassandraRelevantProperties.SENSORS_VIA_NATIVE_PROTOCOL.setBoolean(true);
                   // Ensure stopSession() waits for all Stage.TRACING futures so that
                   // system_traces.sessions is durable before we query it after the call.
                   int prevTimeout = TraceStateImpl.WAIT_FOR_PENDING_EVENTS_TIMEOUT_SECS;
                   TraceStateImpl.WAIT_FOR_PENDING_EVENTS_TIMEOUT_SECS = 60;
                   TimeUUID sessionId = TimeUUID.Generator.nextTimeUUID();
                   result[1] = sessionId.asUUID();
                   Tracing.instance.newSession(ClientState.forInternalCalls(), sessionId, Collections.emptyMap());
                   // begin() writes the system_traces.sessions row — mirrors what QueryMessage does
                   // before executing the CQL statement in the native protocol handler.
                   Tracing.instance.begin("Execute CQL3 query", null, Collections.emptyMap());
                   try
                   {
                       result[0] = executeWithResult(insert).getCustomPayload();
                   }
                   finally
                   {
                       // stopSession() calls waitForPendingEvents(), which (with the timeout set above)
                       // blocks until all Stage.TRACING futures complete — guaranteeing the sessions
                       // row is written before we query system_traces below.
                       Tracing.instance.stopSession();
                       TraceStateImpl.WAIT_FOR_PENDING_EVENTS_TIMEOUT_SECS = prevTimeout;
                   }
               })
               .accept(tracedResult);
        @SuppressWarnings("unchecked")
        Map<String, ByteBuffer> payloadTraced = (Map<String, ByteBuffer>) tracedResult[0];
        UUID sessionId = (UUID) tracedResult[1];
        Assertions.assertThat(payloadTraced)
                  .describedAs("Traced INSERT must carry sensor payload")
                  .isNotNull()
                  .containsKey(expectedHeader);
        double wmuTraced = ByteBufferUtil.toDouble(payloadTraced.get(expectedHeader));

        // Verify tracing was genuinely active: system_traces.sessions must contain a row for
        // our session_id, written by TraceStateImpl when the query started.
        AtomicBoolean traceSessionExists = new AtomicBoolean(false);
        cluster.get(1).acceptsOnInstance(
               (IIsolatedExecutor.SerializableConsumer<AtomicBoolean>)
               (flag) -> {
                   UntypedResultSet rows = QueryProcessor.executeInternal(
                   "SELECT session_id FROM " + SchemaConstants.TRACE_KEYSPACE_NAME + '.' + TraceKeyspace.SESSIONS + " WHERE session_id = ?",
                   sessionId);
                   flag.set(rows != null && !rows.isEmpty());
               })
               .accept(traceSessionExists);
        Assertions.assertThat(traceSessionExists.get())
                  .describedAs("system_traces.sessions must contain a row for session %s — confirms tracing was active", sessionId)
                  .isTrue();

        // Trace writes go to system_traces on a separate TRACING thread with an isolated sensor set.
        // The user table's WRITE_COST must be unchanged — not inflated by trace writes.
        Assertions.assertThat(wmuTraced)
                  .describedAs("Enabling tracing must not inflate WRITE_COST for the user table")
                  .isEqualTo(wmuNoTrace);
    }
}
