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

package org.apache.cassandra.test.microbench.index.sai;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Benchmarks a SAI query with the partition key under OR, with and without an index on the partition key, on the table
 * of {@link AbstractDisjunctionBench}. Without the index the query needs ALLOW FILTERING, and it is a scan of the table.
 * The setup fails if the query doesn't return the expected number of rows.
 * <p>
 * Run with {@code ant microbench -Dbenchmark.name=PartitionKeyDisjunctionBench}.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 3, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 3, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = { "-Xms4G", "-Xmx4G" })
@Threads(1)
public class PartitionKeyDisjunctionBench extends AbstractDisjunctionBench
{
    private static final String PARTITION_KEY = "k = ? OR " + TAX;

    @Param({ "0.001", "0.01" })
    public double selectivity;

    @Param({ "true", "false" })
    public boolean flushed;

    @Param({ "false", "true" })
    public boolean indexPartitionKey;

    private String suffix;

    @Override
    protected double selectivity()
    {
        return selectivity;
    }

    @Override
    protected boolean flushed()
    {
        return flushed;
    }

    @Override
    protected boolean indexPartitionKey()
    {
        return indexPartitionKey;
    }

    @Override
    protected void checkQueries()
    {
        suffix = indexPartitionKey ? "" : " ALLOW FILTERING";
        // the query selects the rows of the partition and those of TAX, which can overlap
        int taxRows = query(TAX, "");
        int rows = query(PARTITION_KEY, suffix, 0);
        if (rows < Math.min(LIMIT, taxRows) || rows > Math.min(LIMIT, taxRows + ROWS / PARTITIONS))
            throw new IllegalStateException(String.format("The query %s returned %d rows, with %d rows matching %s",
                                                          PARTITION_KEY, rows, taxRows, TAX));
    }

    @Benchmark
    public int partitionKey()
    {
        return query(PARTITION_KEY, suffix, ThreadLocalRandom.current().nextInt(PARTITIONS));
    }
}
