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

package org.apache.cassandra.sensors;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that the coordinator correctly populates {@link Type#READ_EXECUTION_TIME} and
 * {@link Type#READ_BYTES} sensors and propagates them to the global {@link SensorsRegistry}.
 * <p>
 * All tests run with RF=1 and the coordinator as the only replica, so all reads execute on the
 * local replica path. {@link org.apache.cassandra.service.StorageProxy.LocalReadRunnable} submits
 * the read to {@link org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator} via
 * {@code accumulateExecutionTimeSensor}, which fires into the request sensors when the threshold
 * of {@code blockFor()} responses is reached.
 * <p>
 * {@link Type#READ_EXECUTION_TIME} reflects only replica execution time: it is measured tightly
 * around {@code ReadCommand.executeLocally()} by {@code LocalReadRunnable} and accumulated via
 * {@link org.apache.cassandra.sensors.ExecutionTimeSensorAccumulator}.
 * {@link Type#READ_BYTES} is accumulated by
 * {@link org.apache.cassandra.sensors.read.TrackingRowIterator} during row iteration.
 * Each test injects a Byteman sleep inside {@code ReadCommand.executeLocally} to assert
 * the execution-time sensor gains at least that much time, and also asserts byte sensors are non-zero.
 * <p>
 * Query execution paths covered:
 * <ul>
 *   <li><b>Range read, non-paging</b> — {@code SELECT *} with no page size routes through
 *       {@link org.apache.cassandra.db.PartitionRangeReadCommand} →
 *       {@code StorageProxy.getRangeSlice} → {@code LocalReadRunnable}, taking the
 *       {@code canSkipPaging == true} fast path. Verifies {@link Type#READ_EXECUTION_TIME} and
 *       {@link Type#READ_BYTES}.</li>
 *   <li><b>Range read, paging</b> — {@code SELECT *} with {@code PageSize.inRows(1)} forces the
 *       {@code execute(Pager,...)} paging path, still routing through
 *       {@code StorageProxy.getRangeSlice} → {@code LocalReadRunnable}.
 *       Verifies {@link Type#READ_EXECUTION_TIME} and {@link Type#READ_BYTES}.</li>
 *   <li><b>Single-partition read, non-paging</b> — {@code SELECT * WHERE key = ?} routes through
 *       {@link org.apache.cassandra.db.SinglePartitionReadCommand} →
 *       {@code StorageProxy.read} → {@code LocalReadRunnable}, taking the
 *       {@code canSkipPaging == true} fast path. Verifies {@link Type#READ_EXECUTION_TIME} and
 *       {@link Type#READ_BYTES}.</li>
 *   <li><b>Single-partition read, paging</b> — {@code SELECT * WHERE key = ?} with
 *       {@code PageSize.inRows(1)} forces the {@code execute(Pager,...)} paging path, routing through
 *       {@code StorageProxy.read} → {@code LocalReadRunnable}.
 *       Verifies {@link Type#READ_EXECUTION_TIME} and {@link Type#READ_BYTES}.</li>
 *   <li><b>Multi-partition read, paging</b> — {@code SELECT * WHERE key IN (...)} with
 *       {@code PageSize.inRows(10)} forces the {@code MultiPartitionPager} path, verifying
 *       {@link Type#READ_BYTES} accumulates across all queried partitions.</li>
 *   <li><b>Multi-partition read, non-paging</b> — {@code SELECT * WHERE key IN (...)} with
 *       no page size, taking the non-paging path.</li>
 *   <li><b>Multi-partition read, GROUP BY</b> — {@code SELECT key, count(*) WHERE key IN (...) GROUP BY key}
 *       exercises aggregation over multiple partitions, verifying {@link Type#READ_BYTES} accumulates across all partitions.</li>
 *   <li><b>GROUP BY spanning several aggregation sub-pages</b> — with {@code aggregation_subpage_size} lowered to
 *       1KiB, single-partition, multi-partition and range {@code GROUP BY} reads are split by
 *       {@code AggregationQueryPager} into several sub-page reads; verifies {@link Type#READ_BYTES} covers all
 *       sub-pages and not just the last one.</li>
 *   <li><b>SERIAL read (v1)</b> — exercises the v1 Paxos path ({@code paxos_variant=v1}).
 *       {@link Type#WRITE_EXECUTION_TIME} must be >= 50ms (Byteman sleeps in Prepare+Propose writes).
 *       {@link Type#READ_EXECUTION_TIME} must be >= 50ms (Byteman sleep in data fetch).</li>
 *   <li><b>SERIAL read (v2)</b> — same assertions over the v2 Paxos path ({@code paxos_variant=v2}).</li>
 * </ul>
 *
 * @see CoordinatorWriteSensorsTest for the write-side counterpart
 * @see ReplicaSensorsTrackingTest for the replica-side counterpart
 */
@RunWith(BMUnitRunner.class)
public class CoordinatorReadSensorsTest
{
    private static final String KEYSPACE = "coordinatorsensorstrackingtest";
    private static final String TABLE = "tbl";
    private static final String TABLE_CLUSTERED = "tbl_clustered";

    /** Number of rows pre-loaded. A page size of 1 forces the paging path when all rows are requested. */
    private static final int NUM_ROWS = 5;

    private ColumnFamilyStore store;
    private ColumnFamilyStore clusteredStore;

    @BeforeClass
    public static void defineSchema() throws Exception
    {
        CassandraRelevantProperties.SENSORS_FACTORY.setString(ActiveSensorsFactory.class.getName());

        SchemaLoader.prepareServer();
        SchemaLoader.startGossiper();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE,
                                                              1, AsciiType.instance, AsciiType.instance, null),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE_CLUSTERED,
                                                              1, AsciiType.instance, AsciiType.instance, AsciiType.instance));
    }

    @Before
    public void before()
    {
        store = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE);
        clusteredStore = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE_CLUSTERED);
        SensorsRegistry.instance.onCreateKeyspace(Keyspace.open(KEYSPACE).getMetadata());
        SensorsRegistry.instance.onCreateTable(store.metadata());
        SensorsRegistry.instance.onCreateTable(clusteredStore.metadata());

        for (int i = 0; i < NUM_ROWS; i++)
            new RowUpdateBuilder(store.metadata(), i, String.valueOf(i))
            .add("val", String.valueOf(i))
            .build()
            .applyUnsafe();
    }

    @After
    public void after()
    {
        store.truncateBlocking();
        clusteredStore.truncateBlocking();
        RequestTracker.instance.set(null);
        SensorsRegistry.instance.clear();
    }

    /**
     * Shared read sensors are not re-entrant: a nested {@code beginSharedReadSensors} on the same thread must be
     * rejected, and must leave the outer instance in place so the outer query can still complete and clean up.
     */
    @Test
    public void testNestedBeginSharedReadSensorsIsRejected()
    {
        boolean assertionsEnabled = false;
        assert assertionsEnabled = true;
        Assume.assumeTrue("requires -ea", assertionsEnabled);

        RequestSensors outer = StorageProxy.beginSharedReadSensors(store.metadata(), ConsistencyLevel.ONE);
        try
        {
            assertThatThrownBy(() -> StorageProxy.beginSharedReadSensors(store.metadata(), ConsistencyLevel.ONE))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("already active");

            assertThat(RequestTracker.instance.get()).as("the rejected nested begin must not replace the outer sensors")
                                                     .isSameAs(outer);
        }
        finally
        {
            StorageProxy.endSharedReadSensors();
        }

        // once ended, a new begin is accepted again
        try
        {
            assertThat(StorageProxy.beginSharedReadSensors(store.metadata(), ConsistencyLevel.ONE)).isNotNull();
        }
        finally
        {
            StorageProxy.endSharedReadSensors();
        }
    }

    // -------------------------------------------------------------------------
    // Non-paging path  (canSkipPaging == true, no PageSize supplied)
    // -------------------------------------------------------------------------

    /**
     * Range read, non-paging path: Byteman sleeps 50 ms inside {@code ReadCommand.executeLocally},
     * which is the timing window measured by {@code LocalReadRunnable}. {@link Type#READ_EXECUTION_TIME}
     * reflects only this replica execution time, so the sensor must gain at least 50 ms.
     */
    @Test
    @BMRule(name = "sleep 50ms in ReadCommand.executeLocally to force read execution time >= 50ms (range, non-paging)",
            targetClass = "org.apache.cassandra.db.ReadCommand",
            targetMethod = "executeLocally",
            targetLocation = "AT ENTRY",
            action = "Thread.sleep(50L)")
    public void testRangeReadNonPaging()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("SELECT * FROM %s.%s", KEYSPACE, TABLE));
        SelectStatement select = (SelectStatement) prepared.statement;

        QueryOptions options = queryOptions(PageSize.NONE);
        select.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double execTime = sensors.getSensor(context, Type.READ_EXECUTION_TIME).get().getValue();
        assertThat(execTime).as("READ_EXECUTION_TIME must be >= 50ms for range non-paging path")
                            .isGreaterThanOrEqualTo(50_000_000.0);
        Sensor registryExecTime = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_EXECUTION_TIME).get();
        assertThat(registryExecTime.getValue()).as("registry READ_EXECUTION_TIME must equal request sensor")
                                               .isEqualTo(execTime);

        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes).as("READ_BYTES must be > 0 for range non-paging path (rows were read)")
                             .isGreaterThan(0.0);
        Sensor registryReadBytes = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_BYTES).get();
        assertThat(registryReadBytes.getValue()).as("registry READ_BYTES must equal request sensor")
                                                .isEqualTo(readBytes);
    }

    // -------------------------------------------------------------------------
    // Paging path  (canSkipPaging == false, PageSize.inRows(1) with NUM_ROWS rows)
    // -------------------------------------------------------------------------

    /**
     * Range read, paging path: Byteman sleeps 50 ms inside {@code ReadCommand.executeLocally},
     * which is the timing window measured by {@code LocalReadRunnable}. Supplying
     * {@code PageSize.inRows(1)} with {@value #NUM_ROWS} rows forces the paging code path through
     * {@code execute(Pager,...)}. {@link Type#READ_EXECUTION_TIME} reflects only this replica
     * execution time, so the sensor must gain at least 50 ms.
     */
    @Test
    @BMRule(name = "sleep 50ms in ReadCommand.executeLocally to force read execution time >= 50ms (range, paging)",
            targetClass = "org.apache.cassandra.db.ReadCommand",
            targetMethod = "executeLocally",
            targetLocation = "AT ENTRY",
            action = "Thread.sleep(50L)")
    public void testRangeReadWithPaging()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("SELECT * FROM %s.%s", KEYSPACE, TABLE));
        SelectStatement select = (SelectStatement) prepared.statement;

        QueryOptions options = queryOptions(PageSize.inRows(1));
        select.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double execTime = sensors.getSensor(context, Type.READ_EXECUTION_TIME).get().getValue();
        assertThat(execTime).as("READ_EXECUTION_TIME must be >= 50ms for range paging path")
                            .isGreaterThanOrEqualTo(50_000_000.0);
        Sensor registryExecTime = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_EXECUTION_TIME).get();
        assertThat(registryExecTime.getValue()).as("registry READ_EXECUTION_TIME must equal request sensor")
                                               .isEqualTo(execTime);

        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes).as("READ_BYTES must be > 0 for range paging path (rows were read)")
                             .isGreaterThan(0.0);
        Sensor registryReadBytes = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_BYTES).get();
        assertThat(registryReadBytes.getValue()).as("registry READ_BYTES must equal request sensor")
                                                .isEqualTo(readBytes);
    }

    // -------------------------------------------------------------------------
    // Single-partition read, non-paging path  (SinglePartitionReadCommand → StorageProxy.read)
    // -------------------------------------------------------------------------

    /**
     * Single-partition read, non-paging path: Byteman sleeps 50 ms inside
     * {@code ReadCommand.executeLocally}, which is the timing window measured by
     * {@code LocalReadRunnable}. {@link Type#READ_EXECUTION_TIME} reflects only this replica
     * execution time, so the sensor must gain at least 50 ms.
     */
    @Test
    @BMRule(name = "sleep 50ms in ReadCommand.executeLocally to force read execution time >= 50ms (single-partition, non-paging)",
            targetClass = "org.apache.cassandra.db.ReadCommand",
            targetMethod = "executeLocally",
            targetLocation = "AT ENTRY",
            action = "Thread.sleep(50L)")
    public void testSinglePartitionReadNonPaging()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("SELECT * FROM %s.%s WHERE key = ?", KEYSPACE, TABLE));
        SelectStatement select = (SelectStatement) prepared.statement;

        QueryOptions options = queryOptionsWithValues(PageSize.NONE, "0");
        select.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double execTime = sensors.getSensor(context, Type.READ_EXECUTION_TIME).get().getValue();
        assertThat(execTime).as("READ_EXECUTION_TIME must be >= 50ms for single-partition non-paging path")
                            .isGreaterThanOrEqualTo(50_000_000.0);
        Sensor registryExecTime = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_EXECUTION_TIME).get();
        assertThat(registryExecTime.getValue()).as("registry READ_EXECUTION_TIME must equal request sensor")
                                               .isEqualTo(execTime);

        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes).as("READ_BYTES must be > 0 for single-partition non-paging path (rows were read)")
                             .isGreaterThan(0.0);
        Sensor registryReadBytes = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_BYTES).get();
        assertThat(registryReadBytes.getValue()).as("registry READ_BYTES must equal request sensor")
                                                .isEqualTo(readBytes);
    }

    // -------------------------------------------------------------------------
    // Single-partition read, paging path  (SinglePartitionReadCommand → StorageProxy.read)
    // -------------------------------------------------------------------------

    /**
     * Single-partition read, paging path: Byteman sleeps 50 ms inside
     * {@code ReadCommand.executeLocally}, which is the timing window measured by
     * {@code LocalReadRunnable}. Supplying {@code PageSize.inRows(1)} forces the
     * {@code execute(Pager,...)} paging path. {@link Type#READ_EXECUTION_TIME} reflects only
     * this replica execution time, so the sensor must gain at least 50 ms.
     */
    @Test
    @BMRule(name = "sleep 50ms in ReadCommand.executeLocally to force read execution time >= 50ms (single-partition, paging)",
            targetClass = "org.apache.cassandra.db.ReadCommand",
            targetMethod = "executeLocally",
            targetLocation = "AT ENTRY",
            action = "Thread.sleep(50L)")
    public void testSinglePartitionReadWithPaging()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("SELECT * FROM %s.%s WHERE key = ?", KEYSPACE, TABLE));
        SelectStatement select = (SelectStatement) prepared.statement;

        QueryOptions options = queryOptionsWithValues(PageSize.inRows(1), "0");
        select.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double execTime = sensors.getSensor(context, Type.READ_EXECUTION_TIME).get().getValue();
        assertThat(execTime).as("READ_EXECUTION_TIME must be >= 50ms for single-partition paging path")
                            .isGreaterThanOrEqualTo(50_000_000.0);
        Sensor registryExecTime = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_EXECUTION_TIME).get();
        assertThat(registryExecTime.getValue()).as("registry READ_EXECUTION_TIME must equal request sensor")
                                               .isEqualTo(execTime);

        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes).as("READ_BYTES must be > 0 for single-partition paging path (rows were read)")
                             .isGreaterThan(0.0);
        Sensor registryReadBytes = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_BYTES).get();
        assertThat(registryReadBytes.getValue()).as("registry READ_BYTES must equal request sensor")
                                                .isEqualTo(readBytes);
    }

    // -------------------------------------------------------------------------
    // Multi-partition read (SinglePartitionReadCommand.Group → StorageProxy.read)
    // -------------------------------------------------------------------------

    /**
     * Multi-partition read, paging path: {@code SELECT * WHERE key IN ('0', '1')} with
     * {@code PageSize.inRows(10)} forces the {@code MultiPartitionPager} path.
     * Verifies that {@link Type#READ_BYTES} accumulates across all queried partitions.
     */
    @Test
    public void testMultiPartitionReadWithPaging()
    {
        testReadBytesAccumulation(String.format("SELECT * FROM %s.%s WHERE key IN ('0', '1')", KEYSPACE, TABLE),
                                  PageSize.inRows(10), "paged multi-partition read", "0", "1");
    }

    /**
     * Multi-partition read, non-paging path (canSkipPaging == true, PageSize.NONE).
     */
    @Test
    public void testMultiPartitionReadNonPaging()
    {
        testReadBytesAccumulation(String.format("SELECT * FROM %s.%s WHERE key IN ('0', '1')", KEYSPACE, TABLE),
                                  PageSize.NONE, "unpaged multi-partition read", "0", "1");
    }

    /**
     * Multi-partition read with GROUP BY: {@code SELECT key, count(*) WHERE key IN ('0', '1') GROUP BY key}
     * forces the aggregation and paging path.
     * Verifies that {@link Type#READ_BYTES} accumulates across all queried partitions.
     */
    @Test
    public void testMultiPartitionReadGroupBy()
    {
        testReadBytesAccumulation(String.format("SELECT key, count(*) FROM %s.%s WHERE key IN ('0', '1') GROUP BY key", KEYSPACE, TABLE),
                                  PageSize.inRows(10), "multi-partition read with GROUP BY", "0", "1");
    }

    // -------------------------------------------------------------------------
    // GROUP BY reads spanning several aggregation sub-pages
    //
    // AggregationQueryPager splits a GROUP BY read into sub-pages of aggregation_subpage_size bytes and issues one
    // underlying read (StorageProxy.read / getRangeSlice) per sub-page. The tests below lower the sub-page size to
    // the 1KiB minimum and use rows large enough that the result spans many sub-pages.
    // -------------------------------------------------------------------------

    private static final int SUB_PAGE_ROWS = 30;
    private static final String LARGE_VALUE = "x".repeat(400);

    /**
     * Single-partition read with GROUP BY on the clustering column: every sub-page is a separate
     * {@code StorageProxy.read} call for the same partition.
     */
    @Test
    public void testSinglePartitionReadGroupByAcrossSubPages()
    {
        for (int i = 0; i < SUB_PAGE_ROWS; i++)
            new RowUpdateBuilder(clusteredStore.metadata(), 1, "p")
            .clustering(String.format("c%02d", i))
            .add("val", LARGE_VALUE)
            .build()
            .applyUnsafe();

        assertReadBytesAcrossSubPages(clusteredStore,
                                      String.format("SELECT key, name, val FROM %s.%s WHERE key = 'p' GROUP BY key, name", KEYSPACE, TABLE_CLUSTERED),
                                      "single-partition read with GROUP BY");
    }

    /**
     * Multi-partition read with GROUP BY: every sub-page reads several partitions, each through its own
     * {@code StorageProxy.read} call.
     */
    @Test
    public void testMultiPartitionReadGroupByAcrossSubPages()
    {
        insertLargePartitions();
        String keys = IntStream.range(0, SUB_PAGE_ROWS).mapToObj(i -> "'big" + i + "'").collect(Collectors.joining(", "));

        assertReadBytesAcrossSubPages(store,
                                      String.format("SELECT key, val FROM %s.%s WHERE key IN (%s) GROUP BY key", KEYSPACE, TABLE, keys),
                                      "multi-partition read with GROUP BY");
    }

    /**
     * Range read with GROUP BY: every sub-page is a separate {@code StorageProxy.getRangeSlice} call.
     */
    @Test
    public void testRangeReadGroupByAcrossSubPages()
    {
        insertLargePartitions();

        assertReadBytesAcrossSubPages(store,
                                      String.format("SELECT key, val FROM %s.%s GROUP BY key", KEYSPACE, TABLE),
                                      "range read with GROUP BY");
    }

    private void insertLargePartitions()
    {
        for (int i = 0; i < SUB_PAGE_ROWS; i++)
            new RowUpdateBuilder(store.metadata(), 1, "big" + i)
            .add("val", LARGE_VALUE)
            .build()
            .applyUnsafe();
    }

    /**
     * Runs {@code query} twice, once with the whole result fitting in a single aggregation sub-page and once with
     * 1KiB sub-pages, and asserts the multi-sub-page run reports at least the {@link Type#READ_BYTES} of the
     * single-sub-page run. The same query is used for both runs so the comparison does not depend on how the selected
     * columns affect the byte count. The check is {@code >=} rather than {@code ==} so the test does not depend on
     * whether sub-paging re-reads rows at sub-page boundaries; the bug being guarded against (only the last
     * sub-page being reported) yields a value far below the single-sub-page figure.
     */
    private void assertReadBytesAcrossSubPages(ColumnFamilyStore cfs, String query, String description)
    {
        PageSize original = DatabaseDescriptor.getAggregationSubPageSize();
        try
        {
            DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(1024 * 1024));
            double singleSubPageBytes = executeAndGetReadBytes(cfs, query);

            DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(1024));
            double multiSubPageBytes = executeAndGetReadBytes(cfs, query);

            assertThat(singleSubPageBytes)
                    .as("%s: the data set must be several times larger than the 1KiB sub-page size", description)
                    .isGreaterThan(4 * 1024.0);
            assertThat(multiSubPageBytes)
                    .as("%s: READ_BYTES must cover every sub-page, not only the last one", description)
                    .isGreaterThanOrEqualTo(singleSubPageBytes);
        }
        finally
        {
            DatabaseDescriptor.setAggregationSubPageSize(original);
        }
    }

    private double executeAndGetReadBytes(ColumnFamilyStore cfs, String query)
    {
        RequestTracker.instance.set(null);
        SensorsRegistry.instance.clear();
        SensorsRegistry.instance.onCreateKeyspace(Keyspace.open(KEYSPACE).getMetadata());
        SensorsRegistry.instance.onCreateTable(store.metadata());
        SensorsRegistry.instance.onCreateTable(clusteredStore.metadata());

        SelectStatement select = (SelectStatement) QueryProcessor.prepareInternal(query).statement;
        // A group page size larger than the number of groups returns the whole result in a single client page
        select.execute(QueryState.forInternalCalls(), queryOptions(PageSize.inRows(1000)), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        return sensors.getSensor(Context.from(cfs.metadata()), Type.READ_BYTES).get().getValue();
    }

    private void testReadBytesAccumulation(String query, PageSize pageSize, String description, String... expectedKeys)
    {
        Context context = Context.from(store.metadata());

        // Measure single partition reads for each expected key
        double expectedTotal = 0;
        for (String key : expectedKeys)
        {
            RequestTracker.instance.set(null);
            QueryProcessor.Prepared prep = QueryProcessor.prepareInternal(
                    String.format("SELECT * FROM %s.%s WHERE key = ?", KEYSPACE, TABLE));
            SelectStatement stmt = (SelectStatement) prep.statement;
            stmt.execute(QueryState.forInternalCalls(), queryOptionsWithValues(PageSize.NONE, key), Dispatcher.RequestTime.forImmediateExecution());
            RequestSensors s = RequestTracker.instance.get();
            assertThat(s).isNotNull();
            double bytes = s.getSensor(context, Type.READ_BYTES).get().getValue();
            assertThat(bytes).isGreaterThan(0.0);
            expectedTotal += bytes;
        }

        RequestTracker.instance.set(null);
        SensorsRegistry.instance.clear();
        SensorsRegistry.instance.onCreateKeyspace(Keyspace.open(KEYSPACE).getMetadata());
        SensorsRegistry.instance.onCreateTable(store.metadata());
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(query);
        SelectStatement select = (SelectStatement) prepared.statement;

        select.execute(QueryState.forInternalCalls(), queryOptions(pageSize), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();

        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes)
                .as("READ_BYTES must be the sum of all queried partitions for %s", description)
                .isEqualTo(expectedTotal);
        Sensor registryReadBytes = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_BYTES).get();
        assertThat(registryReadBytes.getValue())
                .as("registry READ_BYTES must equal request sensor")
                .isEqualTo(readBytes);
    }

    // -------------------------------------------------------------------------
    // SERIAL read  (readWithPaxos path) — v1 and v2
    // -------------------------------------------------------------------------

    /**
     * SERIAL read over the v1 Paxos path ({@code paxos_variant=v1}).
     * See {@link #assertSerialRead()} for the full assertion contract.
     */
    @Test
    @BMRules(rules = {
        @BMRule(name = "sleep 50ms at Runnable.run in trackPaxosBytes(TableMetadata) to delay Prepare write (v1 SERIAL)",
                targetClass = "org.apache.cassandra.db.SystemKeyspace",
                targetMethod = "trackPaxosBytes(org.apache.cassandra.schema.TableMetadata,java.lang.Runnable)",
                targetLocation = "AT INVOKE Runnable.run",
                action = "Thread.sleep(50L)"),
        @BMRule(name = "sleep 50ms at Runnable.run in trackPaxosBytes(Commit) to delay Propose write (v1 SERIAL)",
                targetClass = "org.apache.cassandra.db.SystemKeyspace",
                targetMethod = "trackPaxosBytes(org.apache.cassandra.service.paxos.Commit,java.lang.Runnable)",
                targetLocation = "AT INVOKE Runnable.run",
                action = "Thread.sleep(50L)"),
        @BMRule(name = "sleep 50ms in ReadCommand.executeLocally to delay data-fetch phase (v1 SERIAL)",
                targetClass = "org.apache.cassandra.db.ReadCommand",
                targetMethod = "executeLocally",
                targetLocation = "AT ENTRY",
                action = "Thread.sleep(50L)")
    })
    public void testSerialReadV1()
    {
        Paxos.setPaxosVariant(Config.PaxosVariant.v1);
        assertSerialRead(Config.PaxosVariant.v1);
    }

    /**
     * SERIAL read over the v2 Paxos path ({@code paxos_variant=v2}).
     * See {@link #assertSerialRead(Config.PaxosVariant)} for the full assertion contract.
     */
    @Test
    @BMRules(rules = {
        @BMRule(name = "sleep 50ms at Runnable.run in trackPaxosBytes(TableMetadata) to delay Prepare write (v2 SERIAL)",
                targetClass = "org.apache.cassandra.db.SystemKeyspace",
                targetMethod = "trackPaxosBytes(org.apache.cassandra.schema.TableMetadata,java.lang.Runnable)",
                targetLocation = "AT INVOKE Runnable.run",
                action = "Thread.sleep(50L)"),
        @BMRule(name = "sleep 50ms at Runnable.run in trackPaxosBytes(Commit) to delay Propose write (v2 SERIAL)",
                targetClass = "org.apache.cassandra.db.SystemKeyspace",
                targetMethod = "trackPaxosBytes(org.apache.cassandra.service.paxos.Commit,java.lang.Runnable)",
                targetLocation = "AT INVOKE Runnable.run",
                action = "Thread.sleep(50L)"),
        @BMRule(name = "sleep 50ms in ReadCommand.executeLocally to delay data-fetch phase (v2 SERIAL)",
                targetClass = "org.apache.cassandra.db.ReadCommand",
                targetMethod = "executeLocally",
                targetLocation = "AT ENTRY",
                action = "Thread.sleep(50L)")
    })
    public void testSerialReadV2()
    {
        Paxos.setPaxosVariant(Config.PaxosVariant.v2);
        assertSerialRead(Config.PaxosVariant.v2);
    }

    /**
     * Shared assertion body for {@link #testSerialReadV1()} and {@link #testSerialReadV2()}.
     * <p>
     * Byteman sleeps 50ms AT INVOKE of {@code Runnable.run} inside {@code SystemKeyspace.trackPaxosBytes},
     * which places the sleep between {@code writeStartNanos = nanoTime()} and the final
     * {@code nanoTime() - writeStartNanos} delta — so it is fully captured in
     * {@link Type#WRITE_EXECUTION_TIME}. The data-fetch step ({@code ReadCommand.executeLocally})
     * also sleeps 50ms, so {@link Type#READ_EXECUTION_TIME} must be >= 50ms.
     * {@link Type#WRITE_BYTES} must be non-zero (system.paxos writes).
     * {@link Type#READ_BYTES} must be non-zero (user-table rows returned).
     */
    private void assertSerialRead(Config.PaxosVariant variant)
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("SELECT * FROM %s.%s WHERE key = ?", KEYSPACE, TABLE));
        SelectStatement select = (SelectStatement) prepared.statement;

        QueryOptions options = serialQueryOptionsWithValues("0");
        select.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        // The data-fetch step (executeLocally) sleeps 50ms, so READ_EXECUTION_TIME >= 50ms.
        double readExecTime = sensors.getSensor(context, Type.READ_EXECUTION_TIME).get().getValue();
        assertThat(readExecTime).as("READ_EXECUTION_TIME must be >= 50ms for SERIAL read (data-fetch slept 50ms)")
                                .isGreaterThanOrEqualTo(50_000_000.0);
        Sensor registryReadExecTime = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_EXECUTION_TIME).get();
        assertThat(registryReadExecTime.getValue()).as("registry READ_EXECUTION_TIME must equal request sensor")
                                                   .isEqualTo(readExecTime);

        if (variant == Config.PaxosVariant.v1)
        {
            // Paxos Prepare and Propose writes each sleep 50ms, so WRITE_EXECUTION_TIME >= 100ms.
            double writeExecTime = sensors.getSensor(context, Type.WRITE_EXECUTION_TIME).get().getValue();
            assertThat(writeExecTime).as("WRITE_EXECUTION_TIME must be >= 100ms for SERIAL read (Paxos Prepare/Propose writes slept 50ms each)")
                                     .isGreaterThanOrEqualTo(100_000_000.0);
            Sensor registryWriteExecTime = SensorsRegistry.instance.getOrCreateSensor(context, Type.WRITE_EXECUTION_TIME).get();
            assertThat(registryWriteExecTime.getValue()).as("registry WRITE_EXECUTION_TIME must equal request sensor")
                                                        .isEqualTo(writeExecTime);
        }
        else
        {
            // V2 doesn't propose (unless required), so time is only 50ms.
            double writeExecTime = sensors.getSensor(context, Type.WRITE_EXECUTION_TIME).get().getValue();
            assertThat(writeExecTime).as("WRITE_EXECUTION_TIME must be >= 50ms for SERIAL read (Paxos Prepare write slept 50ms)")
                                     .isGreaterThanOrEqualTo(50_000_000.0);
            Sensor registryWriteExecTime = SensorsRegistry.instance.getOrCreateSensor(context, Type.WRITE_EXECUTION_TIME).get();
            assertThat(registryWriteExecTime.getValue()).as("registry WRITE_EXECUTION_TIME must equal request sensor")
                                                        .isEqualTo(writeExecTime);
        }

        double writeBytes = sensors.getSensor(context, Type.WRITE_BYTES).get().getValue();
        assertThat(writeBytes).as("WRITE_BYTES must be > 0 for SERIAL read (system.paxos writes during Prepare+Propose)")
                              .isGreaterThan(0.0);
        Sensor registryWriteBytes = SensorsRegistry.instance.getOrCreateSensor(context, Type.WRITE_BYTES).get();
        assertThat(registryWriteBytes.getValue()).as("registry WRITE_BYTES must equal request sensor")
                                                .isEqualTo(writeBytes);

        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes).as("READ_BYTES must be > 0 for SERIAL read (rows were read)")
                             .isGreaterThan(0.0);
        Sensor registryReadBytes = SensorsRegistry.instance.getOrCreateSensor(context, Type.READ_BYTES).get();
        assertThat(registryReadBytes.getValue()).as("registry READ_BYTES must equal request sensor")
                                               .isEqualTo(readBytes);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static QueryOptions queryOptions(PageSize pageSize)
    {
        return QueryOptions.create(
                ConsistencyLevel.ONE,
                Collections.emptyList(),
                false,
                pageSize,
                null,
                null,
                ProtocolVersion.CURRENT,
                KEYSPACE);
    }

    private static QueryOptions queryOptionsWithValues(PageSize pageSize, String... values)
    {
        List<ByteBuffer> boundValues = new ArrayList<>();
        for (String v : values)
            boundValues.add(AsciiType.instance.fromString(v));
        return QueryOptions.create(
                ConsistencyLevel.ONE,
                boundValues,
                false,
                pageSize,
                null,
                null,
                ProtocolVersion.CURRENT,
                KEYSPACE);
    }

    private static QueryOptions serialQueryOptionsWithValues(String... values)
    {
        List<ByteBuffer> boundValues = new ArrayList<>();
        for (String v : values)
            boundValues.add(AsciiType.instance.fromString(v));
        return QueryOptions.create(
                ConsistencyLevel.SERIAL,
                boundValues,
                false,
                PageSize.NONE,
                null,
                null,
                ProtocolVersion.CURRENT,
                KEYSPACE);
    }
}
