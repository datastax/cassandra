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

import java.util.Collections;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.cql3.statements.UpdateStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@link Type#READ_COST}, {@link Type#WRITE_COST}, and {@link Type#TOTAL_COST} sensors
 * are populated correctly after real CQL operations when {@link TestCostCalculator} is injected via
 * the {@link CassandraRelevantProperties#SENSORS_COST_CALCULATOR} system property.
 *
 * <p>{@link TestCostCalculator} uses a simple additive formula:
 * <pre>
 *   readCost  = read_bytes
 *   writeCost = write_bytes + index_write_bytes
 *   totalCost = sum(READ_COST) + sum(WRITE_COST)
 * </pre>
 * This lets tests assert exact cost values directly from the byte sensors.
 *
 * <p>Eight code paths are covered:
 * <ul>
 *   <li><b>Range SELECT</b> — exercises the read path; asserts READ_COST = READ_BYTES and
 *       TOTAL_COST = READ_COST.</li>
 *   <li><b>Single-partition SELECT</b> — same assertions on the single-partition read path; also asserts
 *       that a regular read has no WRITE_COST.</li>
 *   <li><b>SERIAL / LOCAL_SERIAL read</b> — goes through {@code StorageProxy.readWithPaxos}, both without
 *       paging and with a defined page size (the paging path of {@code SelectStatement}); asserts
 *       WRITE_COST = WRITE_BYTES (Paxos writes) and TOTAL_COST = READ_COST + WRITE_COST.</li>
 *   <li><b>INSERT</b> — exercises the standard write path; asserts WRITE_COST = WRITE_BYTES and
 *       TOTAL_COST = WRITE_COST.</li>
 *   <li><b>Unlogged batch</b> — same path as single INSERT via {@code StorageProxy.mutate()};
 *       asserts WRITE_COST = WRITE_BYTES and TOTAL_COST = WRITE_COST.</li>
 *   <li><b>Logged batch</b> — goes through {@code StorageProxy.mutateAtomically()};
 *       asserts WRITE_COST = WRITE_BYTES and TOTAL_COST = WRITE_COST.</li>
 *   <li><b>Counter update</b> — counter path via {@code StorageProxy.mutateCounter()};
 *       asserts WRITE_COST = WRITE_BYTES and TOTAL_COST = WRITE_COST.</li>
 *   <li><b>CAS (INSERT IF NOT EXISTS)</b> — exercises the Paxos path; asserts READ_COST = READ_BYTES,
 *       WRITE_COST = WRITE_BYTES, and TOTAL_COST = READ_COST + WRITE_COST.</li>
 * </ul>
 */
@RunWith(BMUnitRunner.class)
public class CoordinatorCostSensorsTest
{
    private static final String KEYSPACE = "coordinatorcosttest";
    private static final String TABLE = "tbl";
    private static final String TABLE_COUNTER = "tbl_counter";

    private ColumnFamilyStore store;
    private ColumnFamilyStore counterStore;

    @BeforeClass
    public static void defineSchema() throws Exception
    {
        CassandraRelevantProperties.SENSORS_FACTORY.setString(ActiveSensorsFactory.class.getName());
        CassandraRelevantProperties.SENSORS_COST_CALCULATOR.setString(TestCostCalculator.class.getName());

        SchemaLoader.prepareServer();
        StorageService.instance.initServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE,
                                                              1, AsciiType.instance, AsciiType.instance, null),
                                    SchemaLoader.counterCFMD(KEYSPACE, TABLE_COUNTER));
    }

    @Before
    public void before()
    {
        store = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE);
        counterStore = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE_COUNTER);
        SensorsRegistry.instance.onCreateKeyspace(Keyspace.open(KEYSPACE).getMetadata());
        SensorsRegistry.instance.onCreateTable(store.metadata());
        SensorsRegistry.instance.onCreateTable(counterStore.metadata());

        // Pre-load a row so reads return non-zero bytes
        new RowUpdateBuilder(store.metadata(), 0, "row0")
                .add("val", "value0")
                .build()
                .applyUnsafe();
    }

    @After
    public void after()
    {
        TestCostCalculator.timeMultiplier = 0.0;
        store.truncateBlocking();
        counterStore.truncateBlocking();
        RequestTracker.instance.set(null);
        SensorsRegistry.instance.clear();
    }

    // ── Range SELECT ──────────────────────────────────────────────────────────────

    @Test
    public void testCoordinatorAddsReadCostRangeRead()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("SELECT * FROM %s.%s", KEYSPACE, TABLE));
        SelectStatement select = (SelectStatement) prepared.statement;
        select.execute(QueryState.forInternalCalls(), queryOptions(PageSize.NONE), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes).as("READ_BYTES must be > 0 (rows were read)").isGreaterThan(0.0);

        double readCost = sensors.getSensor(Context.from(sensors), Type.READ_COST).get().getValue();
        assertThat(readCost).as("READ_COST must equal READ_BYTES").isEqualTo(readBytes);

        double totalCostBytes = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES).get().getValue();
        assertThat(totalCostBytes).as("TOTAL_COST_BYTES must equal READ_COST for a pure read").isEqualTo(readCost);

        double totalCostTime = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME).get().getValue();
        assertThat(totalCostTime).as("TOTAL_COST_TIME must be 0 for a pure read").isEqualTo(0.0);

        double totalCost = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST).get().getValue();
        assertThat(totalCost).as("TOTAL_COST must equal READ_COST for a pure read").isEqualTo(readCost);
        assertThat(totalCost).as("TOTAL_COST must equal TOTAL_COST_BYTES + TOTAL_COST_TIME").isEqualTo(totalCostBytes + totalCostTime);

        // Cost sensors must also be reflected in the global registry
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.READ_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(readCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostBytes));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME))
                .as("Zero-valued TOTAL_COST_TIME is not synced to global registry")
                .isEmpty();
    }

    // ── Single-partition SELECT ────────────────────────────────────────────────────

    @Test
    public void testCoordinatorAddsReadCostSinglePartitionRead()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("SELECT * FROM %s.%s WHERE key = 'row0'", KEYSPACE, TABLE));
        SelectStatement select = (SelectStatement) prepared.statement;
        select.execute(QueryState.forInternalCalls(), queryOptions(PageSize.NONE), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes).as("READ_BYTES must be > 0 (row was read)").isGreaterThan(0.0);

        double readCost = sensors.getSensor(Context.from(sensors), Type.READ_COST).get().getValue();
        assertThat(readCost).as("READ_COST must equal READ_BYTES").isEqualTo(readBytes);

        double totalCostBytes = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES).get().getValue();
        assertThat(totalCostBytes).as("TOTAL_COST_BYTES must equal READ_COST for a pure read").isEqualTo(readCost);

        double totalCostTime = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME).get().getValue();
        assertThat(totalCostTime).as("TOTAL_COST_TIME must be 0 for a pure read").isEqualTo(0.0);

        double totalCost = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST).get().getValue();
        assertThat(totalCost).as("TOTAL_COST must equal READ_COST for a pure read").isEqualTo(readCost);
        assertThat(totalCost).as("TOTAL_COST must equal TOTAL_COST_BYTES + TOTAL_COST_TIME").isEqualTo(totalCostBytes + totalCostTime);

        assertThat(sensors.getSensor(Context.from(sensors), Type.WRITE_COST))
                .as("WRITE_COST must not be registered for a non-SERIAL read")
                .isEmpty();

        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.READ_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(readCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostBytes));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME))
                .as("Zero-valued TOTAL_COST_TIME is not synced to global registry")
                .isEmpty();
    }

    // ── SERIAL read ───────────────────────────────────────────────────────────────

    @Test
    public void testCoordinatorAddsReadAndWriteCostSerialRead()
    {
        assertReadAndWriteCostForSerialRead(ConsistencyLevel.SERIAL, PageSize.NONE);
    }

    @Test
    public void testCoordinatorAddsReadAndWriteCostLocalSerialRead()
    {
        assertReadAndWriteCostForSerialRead(ConsistencyLevel.LOCAL_SERIAL, PageSize.NONE);
    }

    @Test
    public void testCoordinatorAddsReadAndWriteCostSerialReadWithPaging()
    {
        // A defined page size routes the read through SelectStatement's Pager-based execute path
        assertReadAndWriteCostForSerialRead(ConsistencyLevel.SERIAL, PageSize.inRows(512));
    }

    @Test
    public void testCoordinatorAddsReadAndWriteCostLocalSerialReadWithPaging()
    {
        // A defined page size routes the read through SelectStatement's Pager-based execute path
        assertReadAndWriteCostForSerialRead(ConsistencyLevel.LOCAL_SERIAL, PageSize.inRows(512));
    }

    private void assertReadAndWriteCostForSerialRead(ConsistencyLevel serialCL, PageSize pageSize)
    {
        // SERIAL/LOCAL_SERIAL reads go through StorageProxy.readWithPaxos: the Paxos Prepare/Propose writes to
        // system.paxos are tracked as WRITE_BYTES, so WRITE_COST must be registered and
        // TOTAL_COST = READ_COST + WRITE_COST.
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("SELECT * FROM %s.%s WHERE key = 'row0'", KEYSPACE, TABLE));
        SelectStatement select = (SelectStatement) prepared.statement;
        select.execute(QueryState.forInternalCalls(), serialQueryOptions(serialCL, pageSize), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes).as("READ_BYTES must be > 0 (row was read)").isGreaterThan(0.0);

        double writeBytes = sensors.getSensor(context, Type.WRITE_BYTES).get().getValue();
        assertThat(writeBytes).as("WRITE_BYTES must be > 0 for %s read (system.paxos writes)", serialCL).isGreaterThan(0.0);

        double readCost = sensors.getSensor(Context.from(sensors), Type.READ_COST).get().getValue();
        assertThat(readCost).as("READ_COST must equal READ_BYTES").isEqualTo(readBytes);

        assertThat(sensors.getSensor(Context.from(sensors), Type.WRITE_COST))
                .as("WRITE_COST must be registered for %s read", serialCL)
                .isPresent();

        double writeCost = sensors.getSensor(Context.from(sensors), Type.WRITE_COST).get().getValue();
        assertThat(writeCost).as("WRITE_COST must equal WRITE_BYTES for %s read", serialCL).isEqualTo(writeBytes);

        double totalCostBytes = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES).get().getValue();
        assertThat(totalCostBytes).as("TOTAL_COST_BYTES must equal READ_COST + WRITE_COST for %s read", serialCL).isEqualTo(readCost + writeCost);

        double totalCostTime = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME).get().getValue();
        assertThat(totalCostTime).as("TOTAL_COST_TIME must be 0 for %s read", serialCL).isEqualTo(0.0);

        double totalCost = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST).get().getValue();
        assertThat(totalCost).as("TOTAL_COST must equal READ_COST + WRITE_COST for %s read", serialCL).isEqualTo(readCost + writeCost);
        assertThat(totalCost).as("TOTAL_COST must equal TOTAL_COST_BYTES + TOTAL_COST_TIME").isEqualTo(totalCostBytes + totalCostTime);

        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.READ_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(readCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.WRITE_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(writeCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostBytes));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME))
                .as("Zero-valued TOTAL_COST_TIME is not synced to global registry")
                .isEmpty();
    }

    // ── INSERT ────────────────────────────────────────────────────────────────────

    @Test
    public void testCoordinatorAddsWriteCostSingleInsert()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("INSERT INTO %s.%s (key, val) VALUES ('k', 'v')", KEYSPACE, TABLE));
        UpdateStatement statement = (UpdateStatement) prepared.statement;
        statement.execute(QueryState.forInternalCalls(), queryOptions(null), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double writeBytes = sensors.getSensor(context, Type.WRITE_BYTES).get().getValue();
        assertThat(writeBytes).as("WRITE_BYTES must be > 0 (data was written)").isGreaterThan(0.0);

        double writeCost = sensors.getSensor(Context.from(sensors), Type.WRITE_COST).get().getValue();
        assertThat(writeCost).as("WRITE_COST must equal WRITE_BYTES + INDEX_WRITE_BYTES")
                             .isEqualTo(writeBytes); // no secondary index, so index bytes = 0

        double totalCostBytes = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES).get().getValue();
        assertThat(totalCostBytes).as("TOTAL_COST_BYTES must equal WRITE_COST for a pure write").isEqualTo(writeCost);

        double totalCostTime = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME).get().getValue();
        assertThat(totalCostTime).as("TOTAL_COST_TIME must be 0 for a pure write").isEqualTo(0.0);

        double totalCost = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST).get().getValue();
        assertThat(totalCost).as("TOTAL_COST must equal WRITE_COST for a pure write").isEqualTo(writeCost);
        assertThat(totalCost).as("TOTAL_COST must equal TOTAL_COST_BYTES + TOTAL_COST_TIME").isEqualTo(totalCostBytes + totalCostTime);

        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.WRITE_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(writeCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostBytes));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME))
                .as("Zero-valued TOTAL_COST_TIME is not synced to global registry")
                .isEmpty();
    }

    // ── Unlogged batch INSERT ──────────────────────────────────────────────────────

    @Test
    public void testCoordinatorAddsWriteCostUnloggedBatch()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("BEGIN UNLOGGED BATCH" +
                              "  INSERT INTO %s.%s (key, val) VALUES ('k1', 'v1');" +
                              "  INSERT INTO %s.%s (key, val) VALUES ('k2', 'v2');" +
                              "APPLY BATCH", KEYSPACE, TABLE, KEYSPACE, TABLE));
        BatchStatement statement = (BatchStatement) prepared.statement;
        statement.execute(QueryState.forInternalCalls(), queryOptions(null), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double writeBytes = sensors.getSensor(context, Type.WRITE_BYTES).get().getValue();
        assertThat(writeBytes).as("WRITE_BYTES must be > 0 (data was written)").isGreaterThan(0.0);

        double writeCost = sensors.getSensor(Context.from(sensors), Type.WRITE_COST).get().getValue();
        assertThat(writeCost).as("WRITE_COST must equal WRITE_BYTES for unlogged batch").isEqualTo(writeBytes);

        double totalCostBytes = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES).get().getValue();
        assertThat(totalCostBytes).as("TOTAL_COST_BYTES must equal WRITE_COST for a pure write").isEqualTo(writeCost);

        double totalCostTime = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME).get().getValue();
        assertThat(totalCostTime).as("TOTAL_COST_TIME must be 0 for a pure write").isEqualTo(0.0);

        double totalCost = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST).get().getValue();
        assertThat(totalCost).as("TOTAL_COST must equal WRITE_COST for a pure write").isEqualTo(writeCost);
        assertThat(totalCost).as("TOTAL_COST must equal TOTAL_COST_BYTES + TOTAL_COST_TIME").isEqualTo(totalCostBytes + totalCostTime);

        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.WRITE_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(writeCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostBytes));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME))
                .as("Zero-valued TOTAL_COST_TIME is not synced to global registry")
                .isEmpty();
    }

    // ── Logged batch INSERT ────────────────────────────────────────────────────────

    @Test
    public void testCoordinatorAddsWriteCostLoggedBatch()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("BEGIN BATCH" +
                              "  INSERT INTO %s.%s (key, val) VALUES ('k1', 'v1');" +
                              "  INSERT INTO %s.%s (key, val) VALUES ('k2', 'v2');" +
                              "APPLY BATCH", KEYSPACE, TABLE, KEYSPACE, TABLE));
        BatchStatement statement = (BatchStatement) prepared.statement;
        statement.execute(QueryState.forInternalCalls(), queryOptions(null), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        double writeBytes = sensors.getSensor(context, Type.WRITE_BYTES).get().getValue();
        assertThat(writeBytes).as("WRITE_BYTES must be > 0 (data was written)").isGreaterThan(0.0);

        double writeCost = sensors.getSensor(Context.from(sensors), Type.WRITE_COST).get().getValue();
        assertThat(writeCost).as("WRITE_COST must equal WRITE_BYTES for logged batch").isEqualTo(writeBytes);

        double totalCostBytes = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES).get().getValue();
        assertThat(totalCostBytes).as("TOTAL_COST_BYTES must equal WRITE_COST for a pure write").isEqualTo(writeCost);

        double totalCostTime = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME).get().getValue();
        assertThat(totalCostTime).as("TOTAL_COST_TIME must be 0 for a pure write").isEqualTo(0.0);

        double totalCost = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST).get().getValue();
        assertThat(totalCost).as("TOTAL_COST must equal WRITE_COST for a pure write").isEqualTo(writeCost);
        assertThat(totalCost).as("TOTAL_COST must equal TOTAL_COST_BYTES + TOTAL_COST_TIME").isEqualTo(totalCostBytes + totalCostTime);

        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.WRITE_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(writeCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostBytes));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME))
                .as("Zero-valued TOTAL_COST_TIME is not synced to global registry")
                .isEmpty();
    }

    // ── Counter update ────────────────────────────────────────────────────────────

    @Test
    public void testCoordinatorAddsWriteCostCounterUpdate()
    {
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("UPDATE %s.%s SET val = val + 1 WHERE key = 'k' AND name = 'n'",
                              KEYSPACE, TABLE_COUNTER));
        UpdateStatement statement = (UpdateStatement) prepared.statement;
        statement.execute(QueryState.forInternalCalls(), queryOptions(null), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(counterStore.metadata());

        double writeBytes = sensors.getSensor(context, Type.WRITE_BYTES).get().getValue();
        assertThat(writeBytes).as("WRITE_BYTES must be > 0 for counter update (data was written)").isGreaterThan(0.0);

        double writeCost = sensors.getSensor(Context.from(sensors), Type.WRITE_COST).get().getValue();
        assertThat(writeCost).as("WRITE_COST must equal WRITE_BYTES for counter update").isEqualTo(writeBytes);

        double totalCostBytes = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES).get().getValue();
        assertThat(totalCostBytes).as("TOTAL_COST_BYTES must equal WRITE_COST for a counter update").isEqualTo(writeCost);

        double totalCostTime = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME).get().getValue();
        assertThat(totalCostTime).as("TOTAL_COST_TIME must be 0 for a counter update").isEqualTo(0.0);

        double totalCost = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST).get().getValue();
        assertThat(totalCost).as("TOTAL_COST must equal WRITE_COST for a counter update").isEqualTo(writeCost);
        assertThat(totalCost).as("TOTAL_COST must equal TOTAL_COST_BYTES + TOTAL_COST_TIME").isEqualTo(totalCostBytes + totalCostTime);

        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.WRITE_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(writeCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostBytes));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME))
                .as("Zero-valued TOTAL_COST_TIME is not synced to global registry")
                .isEmpty();
    }

    // ── CAS (INSERT IF NOT EXISTS) ─────────────────────────────────────────────────

    @Test
    public void testCoordinatorAddsReadAndWriteCostCas()
    {
        // CAS registers both READ_COST and WRITE_COST sensors on the same context (see StorageProxy.cas),
        // so TOTAL_COST = READ_COST + WRITE_COST.
        QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                String.format("INSERT INTO %s.%s (key, val) VALUES ('cas_k', 'cas_v') IF NOT EXISTS", KEYSPACE, TABLE));
        UpdateStatement statement = (UpdateStatement) prepared.statement;
        statement.execute(QueryState.forInternalCalls(), casQueryOptions(), Dispatcher.RequestTime.forImmediateExecution());

        RequestSensors sensors = RequestTracker.instance.get();
        assertThat(sensors).isNotNull();
        Context context = Context.from(store.metadata());

        // INSERT IF NOT EXISTS on an empty table: no user-table rows returned → READ_BYTES = 0.
        // READ_BYTES is non-zero only when the target row already exists (condition-check read returns rows).
        double readBytes = sensors.getSensor(context, Type.READ_BYTES).get().getValue();
        assertThat(readBytes).as("READ_BYTES must be >= 0 for CAS (no user-table row exists)").isGreaterThanOrEqualTo(0.0);

        double writeBytes = sensors.getSensor(context, Type.WRITE_BYTES).get().getValue();
        assertThat(writeBytes).as("WRITE_BYTES must be > 0 for CAS (data was committed)").isGreaterThan(0.0);

        // READ_COST = 0 when READ_BYTES = 0 (no user-table rows); CostCalculator skips zero-valued sensors.
        double readCost = sensors.getSensor(Context.from(sensors), Type.READ_COST)
                                 .map(Sensor::getValue).orElse(0.0);
        assertThat(readCost).as("READ_COST must equal READ_BYTES").isEqualTo(readBytes);

        double writeCost = sensors.getSensor(Context.from(sensors), Type.WRITE_COST).get().getValue();
        assertThat(writeCost).as("WRITE_COST must equal WRITE_BYTES").isEqualTo(writeBytes);

        double totalCostBytes = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES).get().getValue();
        assertThat(totalCostBytes).as("TOTAL_COST_BYTES must equal READ_COST + WRITE_COST").isEqualTo(readCost + writeCost);

        double totalCostTime = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME).get().getValue();
        assertThat(totalCostTime).as("TOTAL_COST_TIME must be 0 for CAS").isEqualTo(0.0);

        double totalCost = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST).get().getValue();
        assertThat(totalCost).as("TOTAL_COST must equal READ_COST + WRITE_COST").isEqualTo(readCost + writeCost);
        assertThat(totalCost).as("TOTAL_COST must equal TOTAL_COST_BYTES + TOTAL_COST_TIME").isEqualTo(totalCostBytes + totalCostTime);

        if (readBytes > 0)
        {
            assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.READ_COST))
                    .isPresent()
                    .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(readCost));
        }
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.WRITE_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(writeCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCost));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostBytes));
        assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME))
                .as("Zero-valued TOTAL_COST_TIME is not synced to global registry")
                .isEmpty();
    }

    @Test
    public void testCoordinatorAddsTimeCostWhenConfigured()
    {
        try
        {
            TestCostCalculator.timeMultiplier = 1.0;
            QueryProcessor.Prepared prepared = QueryProcessor.prepareInternal(
                    String.format("INSERT INTO %s.%s (key, val) VALUES ('k_time', 'v_time')", KEYSPACE, TABLE));
            UpdateStatement statement = (UpdateStatement) prepared.statement;
            statement.execute(QueryState.forInternalCalls(), queryOptions(null), Dispatcher.RequestTime.forImmediateExecution());

            RequestSensors sensors = RequestTracker.instance.get();
            assertThat(sensors).isNotNull();

            double totalCostBytes = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES).get().getValue();
            assertThat(totalCostBytes).as("TOTAL_COST_BYTES must be > 0").isGreaterThan(0.0);

            double totalCostTime = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME).get().getValue();
            assertThat(totalCostTime).as("TOTAL_COST_TIME must be > 0 when timeMultiplier > 0").isGreaterThan(0.0);

            double totalCost = sensors.getSensor(Context.from(sensors), Type.TOTAL_COST).get().getValue();
            assertThat(totalCost).as("TOTAL_COST must equal TOTAL_COST_BYTES + TOTAL_COST_TIME").isEqualTo(totalCostBytes + totalCostTime);

            assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_BYTES))
                    .isPresent()
                    .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostBytes));
            assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST_TIME))
                    .isPresent()
                    .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCostTime));
            assertThat(SensorsRegistry.instance.getSensor(Context.from(sensors), Type.TOTAL_COST))
                    .isPresent()
                    .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(totalCost));
        }
        finally
        {
            TestCostCalculator.timeMultiplier = 0.0;
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────────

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

    private static QueryOptions serialQueryOptions(ConsistencyLevel serialCL, PageSize pageSize)
    {
        return QueryOptions.create(
                serialCL,
                Collections.emptyList(),
                false,
                pageSize,
                null,
                null,
                ProtocolVersion.CURRENT,
                KEYSPACE);
    }

    private static QueryOptions casQueryOptions()
    {
        return QueryOptions.create(
                ConsistencyLevel.ONE,
                Collections.emptyList(),
                false,
                null,
                null,
                ConsistencyLevel.SERIAL,
                ProtocolVersion.CURRENT,
                KEYSPACE);
    }
}
