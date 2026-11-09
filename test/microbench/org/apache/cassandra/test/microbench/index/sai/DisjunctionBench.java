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
 * Benchmarks SAI queries with the OR operator at different selectivities, against the queries they can be compared with,
 * on the table of {@link AbstractDisjunctionBench}. The queries on the partition key are in
 * {@link PartitionKeyDisjunctionBench}. The setup fails if a query doesn't return the expected number of rows.
 * <p>
 * Run with {@code ant microbench -Dbenchmark.name=DisjunctionBench}.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 3, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 3, timeUnit = TimeUnit.SECONDS)
@Fork(value = 1, jvmArgsAppend = { "-Xms4G", "-Xmx4G" })
@Threads(1)
public class DisjunctionBench extends AbstractDisjunctionBench
{
    /** A query where each branch relaxes the criteria of the previous one, so it selects the rows of {@link #TAX}. */
    private static final String RELAXING = String.format("(%s AND %s AND %s) OR (%s AND %s) OR (%s)", TAX, LAST, DOB, TAX, LAST, TAX);

    /** The same shape with different values, so no branch is redundant. */
    private static final String DIFFERENT = String.format("(%s AND %s AND %s) OR (tax = 't1' AND last = 'l1') OR (tax = 't2')", TAX, LAST, DOB);

    private static final String TWO_COLUMNS = TAX + " OR " + LAST;

    private static final String UNINDEXED = TAX + " OR unindexed = 'u0'";

    /** Query option that disables the cost-based search of the query plan. */
    private static final String NO_OPTIMIZATIONS = " WITH optimizer_options = {'query_optimization_level': 0}";

    @Param({ "0.0001", "0.001", "0.01", "0.1" })
    public double selectivity;

    @Param({ "true", "false" })
    public boolean flushed;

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
    protected void checkQueries()
    {
        // the relaxing branches select the rows of their last branch, and every query selects some rows
        int taxRows = query(TAX, "");
        checkRows(RELAXING, query(RELAXING, ""), taxRows);
        checkRows(RELAXING + NO_OPTIMIZATIONS, query(RELAXING, NO_OPTIMIZATIONS), taxRows);
        for (String where : new String[]{ TAX, DIFFERENT, TWO_COLUMNS })
            checkSomeRows(where, query(where, ""));
        checkSomeRows(UNINDEXED, query(UNINDEXED, " ALLOW FILTERING"));
    }

    /** What a query whose OR branches all select the same rows can cost at best. */
    @Benchmark
    public int singlePredicate()
    {
        return query(TAX, "");
    }

    @Benchmark
    public int relaxingBranches()
    {
        return query(RELAXING, "");
    }

    @Benchmark
    public int relaxingBranchesWithoutOptimizations()
    {
        return query(RELAXING, NO_OPTIMIZATIONS);
    }

    @Benchmark
    public int differentBranches()
    {
        return query(DIFFERENT, "");
    }

    @Benchmark
    public int twoColumns()
    {
        return query(TWO_COLUMNS, "");
    }

    /** What the query costs when a column isn't indexed: a scan of the table. */
    @Benchmark
    public int unindexedColumn()
    {
        return query(UNINDEXED, " ALLOW FILTERING");
    }
}
