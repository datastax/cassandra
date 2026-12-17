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

/**
 * Test-only {@link CostCalculator} implementing a simple additive cost formula:
 * <pre>
 *   readCost  = sum of READ_BYTES across all table contexts
 *   writeCost = sum of (WRITE_BYTES + INDEX_WRITE_BYTES) across all table contexts
 *   totalCost = readCost + writeCost
 * </pre>
 * <p>
 * Kept in test sources so that the production tree ships only the {@link NoOpCostCalculator},
 * while unit tests can still assert non-zero cost values.
 */
public class TestCostCalculator implements CostCalculator
{
    public static volatile double timeMultiplier = 0.0;

    @Override
    public Cost computeReadCost(RequestSensors sensors)
    {
        if (sensors == null)
            return new Cost(0.0, 0.0, 0.0);

        double bytes = sensors.getSensors(s -> s.getType() == Type.READ_BYTES && !s.getContext().isRequestContext())
                              .stream()
                              .mapToDouble(Sensor::getValue)
                              .sum();
        double time = timeMultiplier == 0.0 ? 0.0
                                            : timeMultiplier * sensors.getSensors(s -> s.getType() == Type.READ_EXECUTION_TIME && !s.getContext().isRequestContext())
                                                                      .stream()
                                                                      .mapToDouble(Sensor::getValue)
                                                                      .sum();
        return new Cost(bytes + time, bytes, time);
    }

    @Override
    public Cost computeWriteCost(RequestSensors sensors)
    {
        if (sensors == null)
            return new Cost(0.0, 0.0, 0.0);

        double bytes = sensors.getSensors(s -> (s.getType() == Type.WRITE_BYTES || s.getType() == Type.INDEX_WRITE_BYTES) && !s.getContext().isRequestContext())
                              .stream()
                              .mapToDouble(Sensor::getValue)
                              .sum();
        double time = timeMultiplier == 0.0 ? 0.0
                                            : timeMultiplier * sensors.getSensors(s -> s.getType() == Type.WRITE_EXECUTION_TIME && !s.getContext().isRequestContext())
                                                                      .stream()
                                                                      .mapToDouble(Sensor::getValue)
                                                                      .sum();
        return new Cost(bytes + time, bytes, time);
    }
}
