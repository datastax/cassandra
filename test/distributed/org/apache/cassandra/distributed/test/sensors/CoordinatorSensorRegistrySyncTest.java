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

package org.apache.cassandra.distributed.test.sensors;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import javax.annotation.Nullable;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryHandler;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IIsolatedExecutor;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.SensorsRegistry;
import org.apache.cassandra.sensors.TestCostCalculator;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.assertj.core.api.Assertions;

/**
 * Verifies that after a distributed request completes, sensor values accumulated by
 * {@link org.apache.cassandra.net.ResponseVerbHandler} from replica responses are visible in the
 * coordinator's {@link org.apache.cassandra.sensors.SensorsRegistry}.
 *
 * <p>Covers single-partition reads, mutations, and multi-partition reads (both paged and unpaged).
 *
 * <p>Uses {@value NODES_COUNT} nodes with {@link ConsistencyLevel#ALL}. Node 1 is always the
 * coordinator; nodes 2 through {@value NODES_COUNT} are remote replicas. Node 2 is used as the
 * per-replica reference in assertions — all remote replicas process the same data so their
 * sensor values are identical.
 *
 * <p>The serial-read tests execute their read at {@code SERIAL} / {@code LOCAL_SERIAL} (routing through
 * {@code StorageProxy.readWithPaxos}) rather than at {@link ConsistencyLevel#ALL}; only their seeding
 * INSERT uses {@code ALL}. They assert on the request-level cost sensors ({@code READ_COST},
 * {@code WRITE_COST}, {@code TOTAL_COST}) via deltas.
 *
 * <p>Each test uses a dedicated table so registry values do not bleed across tests (the cluster
 * and its registries are shared for the lifetime of the test class).
 *
 * <p>Queries are executed via {@code acceptsOnInstance} using an {@link AtomicReference} to
 * ferry registry values back across the in-process classloader boundary.
 */
public class CoordinatorSensorRegistrySyncTest extends TestBaseImpl
{
    private static final int NODES_COUNT = 3;
    private static final ConsistencyLevel CONSISTENCY_LEVEL = ConsistencyLevel.ALL;

    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws IOException
    {
        CassandraRelevantProperties.SENSORS_FACTORY.setString(ActiveSensorsFactory.class.getName());
        CassandraRelevantProperties.SENSORS_COST_CALCULATOR.setString(TestCostCalculator.class.getName());
        cluster = init(Cluster.build(NODES_COUNT).start());
    }

    @AfterClass
    public static void teardownCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    /**
     * Verifies write sensor propagation via {@code StorageProxy.mutate()}.
     *
     * <p>WRITE_COST is computed at the coordinator using the measured write latency and the aggregated
     * WRITE_BYTES collected from replicas. Replicas do not compute WRITE_COST themselves.
     * {@code WRITE_BYTES} from all remote replicas is identical (same row), so the coordinator
     * total must divide evenly by the per-replica value.
     */
    @Test
    public void testWriteSensorsSyncedToRegistry()
    {
        String tbl = "tbl_write_sync";
        cluster.schemaChange(withKeyspace("CREATE TABLE IF NOT EXISTS %s." + tbl + " (pk int PRIMARY KEY, v1 text)"));

        AtomicReference<double[]> coordinatorRef = new AtomicReference<>();
        cluster.get(1).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> {
            ResultMessage<?> result = executeWithResult(withKeyspace("INSERT INTO %s." + tbl + " (pk, v1) VALUES (1, 'hello')"));
            if (!(result instanceof ResultMessage.Void))
                throw new AssertionError("INSERT expected ResultMessage.Void but got: " + result);
            r.set(new double[]{ registryValueOnNode(tbl, Type.WRITE_BYTES),
                                registryValueOnNode(null, Type.WRITE_COST) });
        }).accept(coordinatorRef);

        AtomicReference<double[]> replicaRef = new AtomicReference<>();
        cluster.get(2).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> r.set(new double[]{ registryValueOnNode(tbl, Type.WRITE_BYTES),
                                                                                                     registryValueOnNode(null, Type.WRITE_COST) })).accept(replicaRef);

        double[] coordinator = coordinatorRef.get();
        double[] replica = replicaRef.get();
        double perReplicaWb = replica[0];

        Assertions.assertThat(perReplicaWb)
                  .describedAs("per-replica WRITE_BYTES on node 2 must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(coordinator[0])
                  .describedAs("coordinator WRITE_BYTES must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(coordinator[0] % perReplicaWb)
                  .describedAs("coordinator WRITE_BYTES must divide evenly by per-replica value")
                  .isEqualTo(0D);
        Assertions.assertThat((long) (coordinator[0] / perReplicaWb))
                  .describedAs("coordinator WRITE_BYTES must equal per-replica value * NODES_COUNT")
                  .isEqualTo(NODES_COUNT);
        // WRITE_COST is only computed on the coordinator — replicas have no WRITE_COST in their registry
        Assertions.assertThat(replica[1])
                  .describedAs("WRITE_COST must be zero on replicas (only computed at coordinator)")
                  .isEqualTo(0D);
        Assertions.assertThat(coordinator[1])
                  .describedAs("coordinator WRITE_COST must be positive")
                  .isGreaterThan(0D);
    }

    /**
     * Verifies read sensor propagation via {@code StorageProxy.read()} — non-paging path.
     *
     * <p>READ_COST is computed at the coordinator using the measured read latency and the aggregated
     * READ_BYTES collected from replicas. Replicas do not compute READ_COST themselves.
     * {@code READ_BYTES} from all remote replicas is identical (same row), so the coordinator
     * total must divide evenly by the per-replica value.
     */
    @Test
    public void testReadSensorsSyncedToRegistry_NoPaging()
    {
        String tbl = "tbl_read_nopaging_sync";
        cluster.schemaChange(withKeyspace("CREATE TABLE IF NOT EXISTS %s." + tbl + " (pk int PRIMARY KEY, v1 text)"));
        cluster.get(1).runOnInstance(() ->
                                     executeWithResult(withKeyspace("INSERT INTO %s." + tbl + " (pk, v1) VALUES (1, 'hello')")));

        AtomicReference<double[]> coordinatorRef = new AtomicReference<>();
        cluster.get(1).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> {
            ResultMessage<?> result = executeWithResultNoPaging(withKeyspace("SELECT * FROM %s." + tbl + " WHERE pk = 1"));
            if (!(result instanceof ResultMessage.Rows))
                throw new AssertionError("SELECT expected ResultMessage.Rows but got: " + result);
            int rowCount = ((ResultMessage.Rows) result).result.size();
            if (rowCount != 1)
                throw new AssertionError("SELECT expected 1 row but got: " + rowCount);
            r.set(new double[]{ registryValueOnNode(tbl, Type.READ_BYTES),
                                registryValueOnNode(null, Type.READ_COST) });
        }).accept(coordinatorRef);

        AtomicReference<double[]> replicaRef = new AtomicReference<>();
        cluster.get(2).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> r.set(new double[]{ registryValueOnNode(tbl, Type.READ_BYTES),
                                                                                                     registryValueOnNode(null, Type.READ_COST) })).accept(replicaRef);

        double[] coordinator = coordinatorRef.get();
        double[] replica = replicaRef.get();
        double perReplicaRb = replica[0];

        Assertions.assertThat(perReplicaRb)
                  .describedAs("per-replica READ_BYTES on node 2 must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(coordinator[0])
                  .describedAs("coordinator READ_BYTES must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(coordinator[0] % perReplicaRb)
                  .describedAs("coordinator READ_BYTES must divide evenly by per-replica value")
                  .isEqualTo(0D);
        Assertions.assertThat((long) (coordinator[0] / perReplicaRb))
                  .describedAs("coordinator READ_BYTES must equal per-replica value * NODES_COUNT")
                  .isEqualTo(NODES_COUNT);
        // READ_COST is only computed on the coordinator — replicas have no READ_COST in their registry
        Assertions.assertThat(replica[1])
                  .describedAs("READ_COST must be zero on replicas (only computed at coordinator)")
                  .isEqualTo(0D);
        Assertions.assertThat(coordinator[1])
                  .describedAs("coordinator READ_COST must be positive")
                  .isGreaterThan(0D);
    }

    /**
     * Verifies read sensor propagation via {@code StorageProxy.read()} — paging path (page size 512).
     * Same assertions as {@link #testReadSensorsSyncedToRegistry_NoPaging()}.
     */
    @Test
    public void testReadSensorsSyncedToRegistry_Paging()
    {
        String tbl = "tbl_read_paging_sync";
        cluster.schemaChange(withKeyspace("CREATE TABLE IF NOT EXISTS %s." + tbl + " (pk int PRIMARY KEY, v1 text)"));
        cluster.get(1).runOnInstance(() ->
                                     executeWithResult(withKeyspace("INSERT INTO %s." + tbl + " (pk, v1) VALUES (1, 'hello')")));

        AtomicReference<double[]> coordinatorRef = new AtomicReference<>();
        cluster.get(1).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> {
            ResultMessage<?> result = executeWithResult(withKeyspace("SELECT * FROM %s." + tbl + " WHERE pk = 1"));
            if (!(result instanceof ResultMessage.Rows))
                throw new AssertionError("SELECT expected ResultMessage.Rows but got: " + result);
            int rowCount = ((ResultMessage.Rows) result).result.size();
            if (rowCount != 1)
                throw new AssertionError("SELECT expected 1 row but got: " + rowCount);
            r.set(new double[]{ registryValueOnNode(tbl, Type.READ_BYTES),
                                registryValueOnNode(null, Type.READ_COST) });
        }).accept(coordinatorRef);

        AtomicReference<double[]> replicaRef = new AtomicReference<>();
        cluster.get(2).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> r.set(new double[]{ registryValueOnNode(tbl, Type.READ_BYTES),
                                                                                                     registryValueOnNode(null, Type.READ_COST) })).accept(replicaRef);

        double[] coordinator = coordinatorRef.get();
        double[] replica = replicaRef.get();
        double perReplicaRb = replica[0];

        Assertions.assertThat(perReplicaRb)
                  .describedAs("per-replica READ_BYTES on node 2 must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(coordinator[0])
                  .describedAs("coordinator READ_BYTES must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(coordinator[0] % perReplicaRb)
                  .describedAs("coordinator READ_BYTES must divide evenly by per-replica value")
                  .isEqualTo(0D);
        Assertions.assertThat((long) (coordinator[0] / perReplicaRb))
                  .describedAs("coordinator READ_BYTES must equal per-replica value * NODES_COUNT")
                  .isEqualTo(NODES_COUNT);
        Assertions.assertThat(replica[1])
                  .describedAs("READ_COST must be zero on replicas (only computed at coordinator)")
                  .isEqualTo(0D);
        Assertions.assertThat(coordinator[1])
                  .describedAs("coordinator READ_COST must be positive")
                  .isGreaterThan(0D);
    }

    /**
     * Verifies read sensor propagation via {@code StorageProxy.read()} for multi-partition reads — non-paging path.
     */
    @Test
    public void testMultiPartitionReadSensorsSyncedToRegistry_NoPaging()
    {
        testMultiPartitionReadSensorsSyncedToRegistry(false);
    }

    /**
     * Verifies read sensor propagation via {@code StorageProxy.read()} for multi-partition reads — paging path.
     */
    @Test
    public void testMultiPartitionReadSensorsSyncedToRegistry_Paging()
    {
        testMultiPartitionReadSensorsSyncedToRegistry(true);
    }

    private void testMultiPartitionReadSensorsSyncedToRegistry(boolean paging)
    {
        String tbl = "tbl_multi_read_" + (paging ? "paging" : "nopaging") + "_sync";
        cluster.schemaChange(withKeyspace("CREATE TABLE IF NOT EXISTS %s." + tbl + " (pk int PRIMARY KEY, v1 text)"));
        cluster.get(1).runOnInstance(() -> {
            executeWithResult(withKeyspace("INSERT INTO %s." + tbl + " (pk, v1) VALUES (1, 'hello 1')"));
            executeWithResult(withKeyspace("INSERT INTO %s." + tbl + " (pk, v1) VALUES (2, 'hello 2')"));
            executeWithResult(withKeyspace("INSERT INTO %s." + tbl + " (pk, v1) VALUES (3, 'hello 3')"));
        });

        AtomicReference<double[]> preCoordinatorRef = new AtomicReference<>();
        cluster.get(1).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> r.set(new double[]{ registryValueOnNode(tbl, Type.READ_BYTES),
                                                                                                     registryValueOnNode(null, Type.READ_COST) })).accept(preCoordinatorRef);

        AtomicReference<double[]> preReplicaRef = new AtomicReference<>();
        cluster.get(2).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> r.set(new double[]{ registryValueOnNode(tbl, Type.READ_BYTES),
                                                                                                     registryValueOnNode(null, Type.READ_COST) })).accept(preReplicaRef);

        AtomicReference<double[]> postCoordinatorRef = new AtomicReference<>();
        cluster.get(1).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> {
            ResultMessage<?> result = paging
                                      ? executeWithResult(withKeyspace("SELECT * FROM %s." + tbl + " WHERE pk IN (1, 2, 3)"))
                                      : executeWithResultNoPaging(withKeyspace("SELECT * FROM %s." + tbl + " WHERE pk IN (1, 2, 3)"));
            if (!(result instanceof ResultMessage.Rows))
                throw new AssertionError("SELECT expected ResultMessage.Rows but got: " + result);
            int rowCount = ((ResultMessage.Rows) result).result.size();
            if (rowCount != 3)
                throw new AssertionError("SELECT expected 3 rows but got: " + rowCount);
            r.set(new double[]{ registryValueOnNode(tbl, Type.READ_BYTES),
                                registryValueOnNode(null, Type.READ_COST) });
        }).accept(postCoordinatorRef);

        AtomicReference<double[]> postReplicaRef = new AtomicReference<>();
        cluster.get(2).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> r.set(new double[]{ registryValueOnNode(tbl, Type.READ_BYTES),
                                                                                                     registryValueOnNode(null, Type.READ_COST) })).accept(postReplicaRef);

        double deltaCoordinatorBytes = postCoordinatorRef.get()[0] - preCoordinatorRef.get()[0];
        double deltaCoordinatorCost = postCoordinatorRef.get()[1] - preCoordinatorRef.get()[1];
        double deltaReplicaBytes = postReplicaRef.get()[0] - preReplicaRef.get()[0];
        double deltaReplicaCost = postReplicaRef.get()[1] - preReplicaRef.get()[1];

        Assertions.assertThat(deltaReplicaBytes)
                  .describedAs("per-replica delta READ_BYTES on node 2 must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(deltaCoordinatorBytes)
                  .describedAs("coordinator delta READ_BYTES must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(deltaCoordinatorBytes % deltaReplicaBytes)
                  .describedAs("coordinator delta READ_BYTES must divide evenly by per-replica delta value")
                  .isEqualTo(0D);
        Assertions.assertThat((long) (deltaCoordinatorBytes / deltaReplicaBytes))
                  .describedAs("coordinator delta READ_BYTES must equal per-replica delta value * NODES_COUNT")
                  .isEqualTo(NODES_COUNT);
        Assertions.assertThat(deltaReplicaCost)
                  .describedAs("delta READ_COST must be zero on replicas (only computed at coordinator)")
                  .isEqualTo(0D);
        Assertions.assertThat(deltaCoordinatorCost)
                  .describedAs("coordinator delta READ_COST must be positive")
                  .isGreaterThan(0D);
    }

    /**
     * Verifies CAS sensor propagation via {@code StorageProxy.cas()}.
     *
     * <p>WRITE_COST and READ_COST are computed at the coordinator from the aggregated WRITE_BYTES and
     * READ_BYTES (gathered from replicas via internode response headers) and the coordinator-measured
     * latency. Replicas do not compute WRITE_COST or READ_COST.
     * The assertions verify positivity for all three sensor types — confirming that sensors
     * were synced for each.
     */
    @Test
    public void testCasSensorsSyncedToRegistry()
    {
        String tbl = "tbl_cas_sync";
        cluster.schemaChange(withKeyspace("CREATE TABLE IF NOT EXISTS %s." + tbl + " (pk int PRIMARY KEY, v1 text)"));
        // seed a row so the IF condition matches and a real Commit is issued
        cluster.get(1).runOnInstance(() ->
                                     executeWithResult(withKeyspace("INSERT INTO %s." + tbl + " (pk, v1) VALUES (1, 'before')")));

        AtomicReference<double[]> coordinatorRef = new AtomicReference<>();
        cluster.get(1).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> {
            ResultMessage<?> result = executeWithResult(withKeyspace("UPDATE %s." + tbl + " SET v1 = 'after' WHERE pk = 1 IF v1 = 'before'"));
            if (!(result instanceof ResultMessage.Rows))
                throw new AssertionError("CAS UPDATE expected ResultMessage.Rows but got: " + result);
            List<java.nio.ByteBuffer> firstRow = ((ResultMessage.Rows) result).result.rows.get(0);
            boolean wasApplied = BooleanType.instance.compose(firstRow.get(0));
            if (!wasApplied)
                throw new AssertionError("CAS UPDATE expected [applied]=true but got false");
            r.set(new double[]{ registryValueOnNode(tbl, Type.WRITE_BYTES),
                                registryValueOnNode(tbl, Type.READ_BYTES),
                                registryValueOnNode(null, Type.WRITE_COST),
                                registryValueOnNode(null, Type.READ_COST) });
        }).accept(coordinatorRef);

        double[] coordinator = coordinatorRef.get();

        Assertions.assertThat(coordinator[0])
                  .describedAs("coordinator WRITE_BYTES must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(coordinator[1])
                  .describedAs("coordinator READ_BYTES must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(coordinator[2])
                  .describedAs("coordinator WRITE_COST must be positive")
                  .isGreaterThan(0D);
        Assertions.assertThat(coordinator[3])
                  .describedAs("coordinator READ_COST must be positive")
                  .isGreaterThan(0D);
    }

    /**
     * Verifies that a {@code SERIAL} read syncs {@code WRITE_COST} (Paxos write work) to the coordinator registry,
     * and that {@code TOTAL_COST} grows by {@code READ_COST + WRITE_COST}.
     *
     * <p>Request-level cost sensors are shared by all tests in this class, so the assertions are on the delta
     * produced by the SERIAL read rather than on absolute values.
     */
    @Test
    public void testSerialReadCostSensorsSyncedToRegistry()
    {
        assertSerialReadCostSensorsSyncedToRegistry("tbl_serial_read_sync", "SERIAL");
    }

    /**
     * Same as {@link #testSerialReadCostSensorsSyncedToRegistry()} for {@code LOCAL_SERIAL}.
     */
    @Test
    public void testLocalSerialReadCostSensorsSyncedToRegistry()
    {
        assertSerialReadCostSensorsSyncedToRegistry("tbl_local_serial_read_sync", "LOCAL_SERIAL");
    }

    private void assertSerialReadCostSensorsSyncedToRegistry(String tbl, String serialCL)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE IF NOT EXISTS %s." + tbl + " (pk int PRIMARY KEY, v1 text)"));
        cluster.get(1).runOnInstance(() ->
                                     executeWithResult(withKeyspace("INSERT INTO %s." + tbl + " (pk, v1) VALUES (1, 'hello')")));

        AtomicReference<double[]> coordinatorRef = new AtomicReference<>();
        cluster.get(1).acceptsOnInstance(
        (IIsolatedExecutor.SerializableConsumer<AtomicReference<double[]>>) r -> {
            double readCostBefore = registryValueOnNode(null, Type.READ_COST);
            double writeCostBefore = registryValueOnNode(null, Type.WRITE_COST);
            double totalCostBefore = registryValueOnNode(null, Type.TOTAL_COST);
            ResultMessage<?> result = executeWithResultSerial(withKeyspace("SELECT * FROM %s." + tbl + " WHERE pk = 1"), serialCL);
            if (!(result instanceof ResultMessage.Rows))
                throw new AssertionError("SELECT expected ResultMessage.Rows but got: " + result);
            r.set(new double[]{ registryValueOnNode(null, Type.READ_COST) - readCostBefore,
                                registryValueOnNode(null, Type.WRITE_COST) - writeCostBefore,
                                registryValueOnNode(null, Type.TOTAL_COST) - totalCostBefore });
        }).accept(coordinatorRef);

        double[] delta = coordinatorRef.get();

        Assertions.assertThat(delta[0])
                  .describedAs("%s read must increase coordinator READ_COST", serialCL)
                  .isGreaterThan(0D);
        Assertions.assertThat(delta[1])
                  .describedAs("%s read must increase coordinator WRITE_COST (Paxos write work)", serialCL)
                  .isGreaterThan(0D);
        Assertions.assertThat(delta[2])
                  .describedAs("%s read must increase coordinator TOTAL_COST by READ_COST + WRITE_COST", serialCL)
                  .isEqualTo(delta[0] + delta[1]);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Returns the registry value of the given {@code type} on the calling node.
     * <p>If {@code table} is {@code null}, looks up the sensor on the request-level
     * {@link Context#request()} context (used for {@link Type#READ_COST},
     * {@link Type#WRITE_COST}, and {@link Type#TOTAL_COST}).
     * Otherwise filters by table name; each test uses a dedicated table so there is at most
     * one sensor per (table, type) pair.
     * Must be {@code static} to be serializable across the in-process classloader boundary.
     */
    private static double registryValueOnNode(@Nullable String table, Type type)
    {
        if (table == null)
            return SensorsRegistry.instance
                   .getSensor(Context.from(new org.apache.cassandra.sensors.ActiveRequestSensors()), type)
                   .map(org.apache.cassandra.sensors.Sensor::getValue)
                   .orElse(0.0);

        return SensorsRegistry.instance
               .getSensorsByType(type)
               .stream()
               .filter(s -> s.getContext().getTable().map(table::equals).orElse(false))
               .mapToDouble(org.apache.cassandra.sensors.Sensor::getValue)
               .findFirst()
               .orElse(0.0);
    }

    /**
     * Executes {@code query} with a page size of 512 rows.
     */
    private static ResultMessage<?> executeWithResult(String query)
    {
        return executeWithResult(query, PageSize.inRows(512));
    }

    /**
     * Executes {@code query} without paging ({@link PageSize#NONE}).
     */
    private static ResultMessage<?> executeWithResultNoPaging(String query)
    {
        return executeWithResult(query, PageSize.NONE);
    }

    /**
     * Executes {@code query} without paging at the given serial consistency level ({@code SERIAL} or
     * {@code LOCAL_SERIAL}), routing through {@code StorageProxy.readWithPaxos}.
     */
    private static ResultMessage<?> executeWithResultSerial(String query, String serialCL)
    {
        QueryHandler.Prepared prepared = QueryProcessor.prepareInternal(query);
        QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.valueOf(serialCL),
                                                   null, false, PageSize.NONE, null, null,
                                                   ProtocolVersion.CURRENT, prepared.keyspace);
        return prepared.statement.execute(QueryProcessor.internalQueryState(), options, Dispatcher.RequestTime.forImmediateExecution());
    }

    private static ResultMessage<?> executeWithResult(String query, PageSize pageSize)
    {
        QueryHandler.Prepared prepared = QueryProcessor.prepareInternal(query);
        org.apache.cassandra.db.ConsistencyLevel cl = org.apache.cassandra.db.ConsistencyLevel
                                                      .fromCode(ConsistencyLevel.valueOf(CONSISTENCY_LEVEL.name()).ordinal());
        QueryOptions options = QueryOptions.create(cl, null, false, pageSize, null, null,
                                                   ProtocolVersion.CURRENT, prepared.keyspace);
        return prepared.statement.execute(QueryProcessor.internalQueryState(), options, Dispatcher.RequestTime.forImmediateExecution());
    }
}
