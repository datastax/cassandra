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

package org.apache.cassandra.sensors;

/**
 * The type of the measurement a {@link Sensor} refers to.
 */
public enum Type
{
    /** Inbound and outbound internode message bytes for a request/response cycle. */
    INTERNODE_BYTES,

    /** Bytes read from storage (memtable or SSTable) on a replica. */
    READ_BYTES,

    /** Bytes written to the primary table memtable on a replica. */
    WRITE_BYTES,

    /** Bytes written to secondary indexes on a replica. */
    INDEX_WRITE_BYTES,

    /**
     * Wall-clock execution time in nanoseconds for a read operation, taken on each replica and the
     * coordinator: please note execution times are not summed up but rather recorded separately, with the coordinator
     * one recording the whole span of a request.
     */
    READ_EXECUTION_TIME,

    /**
     * Wall-clock execution time in nanoseconds for a write operation, taken on each replica and the
     * coordinator: please note execution times are not summed up but rather recorded separately, with the coordinator
     * one recording the whole span of a request.
     */
    WRITE_EXECUTION_TIME,

    /**
     * Cost of a read operation as computed by the coordinator, based on registered sensors on replica and coordinator.
     */
    READ_COST,

    /**
     * Cost of a write operation as computed by the coordinator, based on registered sensors on replica and coordinator.
     */
    WRITE_COST,

    /**
     * Total cost of a request as computed on the coordinator: represents
     * the combined cost of all read and write operations within a single request (as a request might have multiple
     * "cost sensors", i.e. a batch across different tables, each with their own "cost sensor").
     */
    TOTAL_COST,

    /**
     * Portion of the total request cost contributed by byte counts (read, write, and index write bytes).
     */
    TOTAL_COST_BYTES,

    /**
     * Portion of the total request cost contributed by execution time (read and write execution time).
     */
    TOTAL_COST_TIME;
}