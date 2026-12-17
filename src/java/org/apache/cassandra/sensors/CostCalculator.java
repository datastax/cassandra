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

import com.google.common.base.Preconditions;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Abstraction for computing a coordinator-level cost for read and write operations using {@link Sensor}s.
 *
 * <p>All three cost sensors — {@link Type#READ_COST}, {@link Type#WRITE_COST}, and
 * {@link Type#TOTAL_COST} — are request-scoped and keyed on {@link Context#from(RequestSensors)}, so there is
 * exactly one of each per request regardless of how many tables were touched.
 *
 * <p>The default implementation is {@link NoOpCostCalculator}, which always returns {@code 0}.
 * A custom implementation can be plugged in by setting the
 * {@link CassandraRelevantProperties#SENSORS_COST_CALCULATOR} system property to a fully-qualified class
 * name; the class must have a no-arg constructor and implement this interface.
 */
public interface CostCalculator
{
    CostCalculator INSTANCE = CassandraRelevantProperties.SENSORS_COST_CALCULATOR.isPresent()
                              ? FBUtilities.construct(CassandraRelevantProperties.SENSORS_COST_CALCULATOR.getString(), "cost calculator")
                              : NoOpCostCalculator.instance;

    /**
     * Represents the cost breakdown for an operation (read or write), partitioned into
     * its total cost, bytes contribution, and execution time contribution.
     */
    class Cost
    {
        public final double total;
        public final double bytes;
        public final double time;

        public Cost(double total, double bytes, double time)
        {
            this.total = total;
            this.bytes = bytes;
            this.time = time;
        }
    }

    /**
     * Computes the read cost for the entire request.
     *
     * @param sensors accumulated sensors for this request (all contexts)
     * @return the read cost breakdown for the request
     */
    Cost computeReadCost(RequestSensors sensors);

    /**
     * Computes the write cost for the entire request.
     *
     * @param sensors accumulated sensors for this request (all contexts)
     * @return the write cost breakdown for the request
     */
    Cost computeWriteCost(RequestSensors sensors);

    /**
     * Populates all cost sensors that are registered in {@code sensors}.
     * <p>
     * Invokes {@link #computeReadCost(RequestSensors)} and {@link #computeWriteCost(RequestSensors)}
     * at most once per request, and populates the registered cost sensors:
     * <ul>
     *   <li>{@link Type#READ_COST}: populated with {@code readCost.total}</li>
     *   <li>{@link Type#WRITE_COST}: populated with {@code writeCost.total}</li>
     *   <li>{@link Type#TOTAL_COST_BYTES}: populated with {@code readCost.bytes + writeCost.bytes}</li>
     *   <li>{@link Type#TOTAL_COST_TIME}: populated with {@code readCost.time + writeCost.time}</li>
     *   <li>{@link Type#TOTAL_COST}: populated with {@code totalCostBytes + totalCostTime}</li>
     * </ul>
     * Sensors for cost types not registered in {@code sensors} are silently skipped.
     * All populated sensors are synced to the global {@link SensorsRegistry} before returning.
     *
     * @param sensors the request sensors for the current request
     */
    static void populateCostSensors(RequestSensors sensors)
    {
        Preconditions.checkNotNull(sensors);

        Context requestContext = Context.from(sensors);
        boolean hasReadOrTotal = sensors.getSensor(requestContext, Type.READ_COST).isPresent()
                                 || sensors.getSensor(requestContext, Type.TOTAL_COST_BYTES).isPresent()
                                 || sensors.getSensor(requestContext, Type.TOTAL_COST_TIME).isPresent()
                                 || sensors.getSensor(requestContext, Type.TOTAL_COST).isPresent();

        boolean hasWriteOrTotal = sensors.getSensor(requestContext, Type.WRITE_COST).isPresent()
                                  || sensors.getSensor(requestContext, Type.TOTAL_COST_BYTES).isPresent()
                                  || sensors.getSensor(requestContext, Type.TOTAL_COST_TIME).isPresent()
                                  || sensors.getSensor(requestContext, Type.TOTAL_COST).isPresent();

        if (!hasReadOrTotal && !hasWriteOrTotal)
            return;

        Cost readCost = hasReadOrTotal ? INSTANCE.computeReadCost(sensors) : null;
        Cost writeCost = hasWriteOrTotal ? INSTANCE.computeWriteCost(sensors) : null;

        double readTotal = readCost != null ? readCost.total : 0.0;
        double readBytes = readCost != null ? readCost.bytes : 0.0;
        double readTime = readCost != null ? readCost.time : 0.0;

        double writeTotal = writeCost != null ? writeCost.total : 0.0;
        double writeBytes = writeCost != null ? writeCost.bytes : 0.0;
        double writeTime = writeCost != null ? writeCost.time : 0.0;

        double totalBytes = readBytes + writeBytes;
        double totalTime = readTime + writeTime;
        double totalCost = totalBytes + totalTime;

        boolean hasCost = false;
        if (readCost != null && sensors.getSensor(requestContext, Type.READ_COST).isPresent())
        {
            sensors.incrementSensor(requestContext, Type.READ_COST, readTotal);
            hasCost = true;
        }
        if (writeCost != null && sensors.getSensor(requestContext, Type.WRITE_COST).isPresent())
        {
            sensors.incrementSensor(requestContext, Type.WRITE_COST, writeTotal);
            hasCost = true;
        }
        if (sensors.getSensor(requestContext, Type.TOTAL_COST_BYTES).isPresent())
        {
            sensors.incrementSensor(requestContext, Type.TOTAL_COST_BYTES, totalBytes);
            hasCost = true;
        }
        if (sensors.getSensor(requestContext, Type.TOTAL_COST_TIME).isPresent())
        {
            sensors.incrementSensor(requestContext, Type.TOTAL_COST_TIME, totalTime);
            hasCost = true;
        }
        if (sensors.getSensor(requestContext, Type.TOTAL_COST).isPresent())
        {
            sensors.incrementSensor(requestContext, Type.TOTAL_COST, totalCost);
            hasCost = true;
        }
        if (hasCost)
            sensors.syncAllSensors();
    }
}
