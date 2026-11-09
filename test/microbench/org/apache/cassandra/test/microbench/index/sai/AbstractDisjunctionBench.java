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

import java.io.IOException;
import java.util.Random;
import java.util.concurrent.ExecutionException;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.index.sai.SAITester;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

/**
 * The table of the benchmarks of SAI queries with the OR operator: {@link #ROWS} rows, either all in the memtable or all
 * in a single sstable. The memtable is sized so that it is not flushed while the rows are written, and the benchmark
 * fails if it finds the rows where they are not expected.
 */
@State(Scope.Benchmark)
public abstract class AbstractDisjunctionBench extends SAITester
{
    protected static final int PARTITIONS = 10_000;
    private static final int ROWS_PER_PARTITION = 100;
    protected static final int ROWS = PARTITIONS * ROWS_PER_PARTITION;

    /** Above what the rows and their index entries take, so that the memtable is not flushed for its size. */
    private static final int MEMTABLE_SPACE_MIB = 3072;

    protected static final String TAX = "tax = 't0'";
    protected static final String LAST = "last = 'l0'";
    protected static final String DOB = "dob = 'd0'";

    /** The LIMIT of the queries: a page. */
    protected static final int LIMIT = 5000;

    private ColumnFamilyStore cfs;
    /** The memtable switches before the rows are written: the creation of an index flushes the, empty, memtable. */
    private long switchesBeforeWrites;
    protected String qualifiedTable;

    /** The fraction of rows that match an equality on an indexed column. */
    protected abstract double selectivity();

    /** Whether the rows are in an sstable or in the memtable. */
    protected abstract boolean flushed();

    /** Whether the partition key column is indexed. */
    protected boolean indexPartitionKey()
    {
        return false;
    }

    /** Checks the rows returned by the queries of the benchmark, before it starts. */
    protected abstract void checkQueries();

    @Setup(Level.Trial)
    public void setup() throws Throwable
    {
        DatabaseDescriptor.daemonInitialization();
        // Set before any memtable, and so their memory pool, is created.
        Config config = DatabaseDescriptor.getRawConfig();
        config.memtable_heap_space = new DataStorageSpec.IntMebibytesBound(MEMTABLE_SPACE_MIB);
        config.memtable_offheap_space = new DataStorageSpec.IntMebibytesBound(MEMTABLE_SPACE_MIB);
        config.memtable_cleanup_threshold = 0.9f;
        CQLTester.setUpClass();
        beforeTest();

        // no commit log, whose size could also flush the memtable
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 } AND durable_writes = false");
        String table = createTable(keyspace, "CREATE TABLE %s (k int, c int, tax text, last text, dob text, unindexed text, PRIMARY KEY (k, c))");
        qualifiedTable = keyspace + '.' + table;
        cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
        cfs.disableAutoCompaction();
        createIndex(keyspace, "CREATE CUSTOM INDEX ON %s(tax) USING 'StorageAttachedIndex'");
        createIndex(keyspace, "CREATE CUSTOM INDEX ON %s(last) USING 'StorageAttachedIndex'");
        createIndex(keyspace, "CREATE CUSTOM INDEX ON %s(dob) USING 'StorageAttachedIndex'");
        if (indexPartitionKey())
            createIndex(keyspace, "CREATE CUSTOM INDEX ON %s(k) USING 'StorageAttachedIndex'");
        waitForTableIndexesQueryable(keyspace, table);
        switchesBeforeWrites = cfs.metric.memtableSwitchCount.getCount();

        Random random = new Random(42);
        int cardinality = Math.max(1, (int) Math.round(1.0 / selectivity()));
        String insert = "INSERT INTO " + qualifiedTable + " (k, c, tax, last, dob, unindexed) VALUES (?, ?, ?, ?, ?, ?)";
        for (int k = 0; k < PARTITIONS; k++)
        {
            for (int c = 0; c < ROWS_PER_PARTITION; c++)
                execute(insert, k, c, value(random, "t", cardinality), value(random, "l", cardinality),
                        value(random, "d", cardinality), value(random, "u", cardinality));
        }

        checkNotFlushed("after the writes");
        if (flushed())
        {
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            checkFlushed();
        }

        checkQueries();
    }

    private static String value(Random random, String prefix, int cardinality)
    {
        return prefix + random.nextInt(cardinality);
    }

    @TearDown(Level.Trial)
    public void teardown() throws IOException, ExecutionException, InterruptedException
    {
        try
        {
            // the measured queries read what the setup left
            if (flushed())
                checkFlushed();
            else
                checkNotFlushed("at the end of the benchmark");
        }
        finally
        {
            CommitLog.instance.shutdownBlocking();
            CQLTester.cleanup();
        }
    }

    /** Runs a query, with {@code suffix} after its LIMIT, and returns the number of rows. */
    protected int query(String where, String suffix, Object... values)
    {
        return execute("SELECT k, c FROM " + qualifiedTable + " WHERE " + where + " LIMIT " + LIMIT + suffix, values).size();
    }

    private void checkNotFlushed(String when)
    {
        long switches = cfs.metric.memtableSwitchCount.getCount() - switchesBeforeWrites;
        int sstables = cfs.getLiveSSTables().size();
        if (switches != 0 || sstables != 0)
            throw new IllegalStateException(String.format("The memtable was flushed %s: %d memtable switches, %d sstables",
                                                          when, switches, sstables));
    }

    private void checkFlushed()
    {
        long switches = cfs.metric.memtableSwitchCount.getCount() - switchesBeforeWrites;
        int sstables = cfs.getLiveSSTables().size();
        boolean emptyMemtable = cfs.getTracker().getView().getCurrentMemtable().isClean();
        if (switches != 1 || sstables != 1 || !emptyMemtable)
            throw new IllegalStateException(String.format("The rows are not in a single sstable: %d memtable switches, %d sstables, memtable %s",
                                                          switches, sstables, emptyMemtable ? "empty" : "not empty"));
    }

    protected static void checkRows(String query, int rows, int expected)
    {
        if (rows != expected)
            throw new IllegalStateException(String.format("The query %s returned %d rows instead of %d", query, rows, expected));
    }

    protected static void checkSomeRows(String query, int rows)
    {
        if (rows == 0)
            throw new IllegalStateException(String.format("The query %s returned no rows", query));
    }
}
