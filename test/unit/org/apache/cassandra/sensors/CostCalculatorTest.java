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

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class CostCalculatorTest
{
    private static final Context TABLE_CTX = new Context("ks", "tbl", "id");

    private SensorsRegistry sensorsRegistry;
    private RequestSensors requestSensors;

    @BeforeClass
    public static void setUpClass()
    {
        CassandraRelevantProperties.SENSORS_COST_CALCULATOR.setString(TestCostCalculator.class.getName());
    }

    @Before
    public void setUp()
    {
        sensorsRegistry = mock(SensorsRegistry.class);
        requestSensors = new ActiveRequestSensors(() -> sensorsRegistry);
        TestCostCalculator.timeMultiplier = 0.0;
    }

    @After
    public void tearDown()
    {
        TestCostCalculator.timeMultiplier = 0.0;
    }

    @Test
    public void testPopulateCostSensors_nullSensors_throwsNullPointerException()
    {
        assertThatThrownBy(() -> CostCalculator.populateCostSensors(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    public void testPopulateCostSensors_noCostSensors_doesNothing()
    {
        // Only table-level sensors registered, no request-scoped cost sensors
        requestSensors.registerSensor(TABLE_CTX, Type.READ_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.READ_BYTES, 1024);

        CostCalculator.populateCostSensors(requestSensors);

        Context requestContext = Context.from(requestSensors);
        assertThat(requestSensors.getSensor(requestContext, Type.READ_COST)).isEmpty();
        assertThat(requestSensors.getSensor(requestContext, Type.WRITE_COST)).isEmpty();
        assertThat(requestSensors.getSensor(requestContext, Type.TOTAL_COST_BYTES)).isEmpty();
        assertThat(requestSensors.getSensor(requestContext, Type.TOTAL_COST_TIME)).isEmpty();
        assertThat(requestSensors.getSensor(requestContext, Type.TOTAL_COST)).isEmpty();
    }

    @Test
    public void testPopulateCostSensors_readCostOnly()
    {
        requestSensors.registerSensor(TABLE_CTX, Type.READ_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.READ_BYTES, 500);

        Context reqCtx = Context.from(requestSensors);
        requestSensors.registerSensor(reqCtx, Type.READ_COST);

        CostCalculator.populateCostSensors(requestSensors);

        assertThat(requestSensors.getSensor(reqCtx, Type.READ_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(500.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.WRITE_COST)).isEmpty();
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_BYTES)).isEmpty();
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_TIME)).isEmpty();
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST)).isEmpty();

        // Verify syncAllSensors was invoked (sensor incremented in registry)
        verify(sensorsRegistry, times(1)).incrementSensor(eq(reqCtx), eq(Type.READ_COST), eq(500.0));
    }

    @Test
    public void testPopulateCostSensors_writeCostOnly()
    {
        requestSensors.registerSensor(TABLE_CTX, Type.WRITE_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.WRITE_BYTES, 300);
        requestSensors.registerSensor(TABLE_CTX, Type.INDEX_WRITE_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.INDEX_WRITE_BYTES, 100);

        Context reqCtx = Context.from(requestSensors);
        requestSensors.registerSensor(reqCtx, Type.WRITE_COST);

        CostCalculator.populateCostSensors(requestSensors);

        assertThat(requestSensors.getSensor(reqCtx, Type.WRITE_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(400.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.READ_COST)).isEmpty();
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_BYTES)).isEmpty();
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_TIME)).isEmpty();
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST)).isEmpty();

        verify(sensorsRegistry, times(1)).incrementSensor(eq(reqCtx), eq(Type.WRITE_COST), eq(400.0));
    }

    @Test
    public void testPopulateCostSensors_allCostSensors_bytesOnly()
    {
        requestSensors.registerSensor(TABLE_CTX, Type.READ_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.READ_BYTES, 600);
        requestSensors.registerSensor(TABLE_CTX, Type.WRITE_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.WRITE_BYTES, 400);

        Context reqCtx = Context.from(requestSensors);
        requestSensors.registerSensor(reqCtx, Type.READ_COST);
        requestSensors.registerSensor(reqCtx, Type.WRITE_COST);
        requestSensors.registerSensor(reqCtx, Type.TOTAL_COST_BYTES);
        requestSensors.registerSensor(reqCtx, Type.TOTAL_COST_TIME);
        requestSensors.registerSensor(reqCtx, Type.TOTAL_COST);

        CostCalculator.populateCostSensors(requestSensors);

        assertThat(requestSensors.getSensor(reqCtx, Type.READ_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(600.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.WRITE_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(400.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(1000.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_TIME))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(0.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(1000.0));
    }

    @Test
    public void testPopulateCostSensors_allCostSensors_bytesAndTime()
    {
        TestCostCalculator.timeMultiplier = 2.0;

        requestSensors.registerSensor(TABLE_CTX, Type.READ_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.READ_BYTES, 500);
        requestSensors.registerSensor(TABLE_CTX, Type.READ_EXECUTION_TIME);
        requestSensors.incrementSensor(TABLE_CTX, Type.READ_EXECUTION_TIME, 50);

        requestSensors.registerSensor(TABLE_CTX, Type.WRITE_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.WRITE_BYTES, 300);
        requestSensors.registerSensor(TABLE_CTX, Type.WRITE_EXECUTION_TIME);
        requestSensors.incrementSensor(TABLE_CTX, Type.WRITE_EXECUTION_TIME, 100);

        Context reqCtx = Context.from(requestSensors);
        requestSensors.registerSensor(reqCtx, Type.READ_COST);
        requestSensors.registerSensor(reqCtx, Type.WRITE_COST);
        requestSensors.registerSensor(reqCtx, Type.TOTAL_COST_BYTES);
        requestSensors.registerSensor(reqCtx, Type.TOTAL_COST_TIME);
        requestSensors.registerSensor(reqCtx, Type.TOTAL_COST);

        CostCalculator.populateCostSensors(requestSensors);

        // readCost: bytes = 500, time = 2 * 50 = 100, total = 600
        // writeCost: bytes = 300, time = 2 * 100 = 200, total = 500
        // totalCostBytes = 500 + 300 = 800
        // totalCostTime = 100 + 200 = 300
        // totalCost = 800 + 300 = 1100
        assertThat(requestSensors.getSensor(reqCtx, Type.READ_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(600.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.WRITE_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(500.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(800.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_TIME))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(300.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(1100.0));
    }

    @Test
    public void testPopulateCostSensors_totalCostSensorsOnly_withoutReadWriteCost()
    {
        TestCostCalculator.timeMultiplier = 1.0;

        requestSensors.registerSensor(TABLE_CTX, Type.READ_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.READ_BYTES, 200);
        requestSensors.registerSensor(TABLE_CTX, Type.WRITE_BYTES);
        requestSensors.incrementSensor(TABLE_CTX, Type.WRITE_BYTES, 300);
        requestSensors.registerSensor(TABLE_CTX, Type.WRITE_EXECUTION_TIME);
        requestSensors.incrementSensor(TABLE_CTX, Type.WRITE_EXECUTION_TIME, 50);

        Context reqCtx = Context.from(requestSensors);
        // Only total cost sensors registered, NOT READ_COST or WRITE_COST
        requestSensors.registerSensor(reqCtx, Type.TOTAL_COST_BYTES);
        requestSensors.registerSensor(reqCtx, Type.TOTAL_COST_TIME);
        requestSensors.registerSensor(reqCtx, Type.TOTAL_COST);

        CostCalculator.populateCostSensors(requestSensors);

        assertThat(requestSensors.getSensor(reqCtx, Type.READ_COST)).isEmpty();
        assertThat(requestSensors.getSensor(reqCtx, Type.WRITE_COST)).isEmpty();
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_BYTES))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(500.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST_TIME))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(50.0));
        assertThat(requestSensors.getSensor(reqCtx, Type.TOTAL_COST))
                .isPresent()
                .hasValueSatisfying(s -> assertThat(s.getValue()).isEqualTo(550.0));
    }

    @Test
    public void testCostClass()
    {
        CostCalculator.Cost cost = new CostCalculator.Cost(10.0, 7.0, 3.0);
        assertThat(cost.total).isEqualTo(10.0);
        assertThat(cost.bytes).isEqualTo(7.0);
        assertThat(cost.time).isEqualTo(3.0);
    }

    @Test
    public void testNoOpCostCalculator()
    {
        NoOpCostCalculator noOp = NoOpCostCalculator.instance;
        CostCalculator.Cost readCost = noOp.computeReadCost(requestSensors);
        assertThat(readCost.total).isEqualTo(0.0);
        assertThat(readCost.bytes).isEqualTo(0.0);
        assertThat(readCost.time).isEqualTo(0.0);

        CostCalculator.Cost writeCost = noOp.computeWriteCost(requestSensors);
        assertThat(writeCost.total).isEqualTo(0.0);
        assertThat(writeCost.bytes).isEqualTo(0.0);
        assertThat(writeCost.time).isEqualTo(0.0);
    }
}
