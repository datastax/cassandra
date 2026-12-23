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

package org.apache.cassandra.db.memtable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import com.google.common.collect.ImmutableList;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;

import static org.apache.cassandra.db.ColumnFamilyStore.FlushReason.UNIT_TESTS;

/// This test is a counterpart to InMemoryTrieConsistencyTest that makes sure TrieMemtable is wiring the trie consistency
/// machinery correctly. Note that this test always applies mutations the same way (with partition-level forced copying)
/// and is effectively doing the same test but checking different correctness properties.
///
/// A problem with this will only appear as intermittent failures, never treat this test as flaky.
@RunWith(Parameterized.class)
public class MemtableThreadedTest extends CQLTester
{
    @Parameterized.Parameter()
    public String memtableClass;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object> parameters()
    {
        return ImmutableList.of("skiplist",
                                "skiplist_sharded",
                                "skiplist_sharded_locking",
                                "trie",
                                "trie_stage1",
                                "trie_stage2",
                                "trie_stage3",
                                "persistent_memory");
    }

    @BeforeClass
    public static void setUp()
    {
        CQLTester.setUpClass();
        CQLTester.prepareServer();
        CQLTester.disablePreparedReuseForTest();
        System.err.println("setupClass done.");
    }

    static String keyspace;
    String table;
    ColumnFamilyStore cfs;

    private static final int COUNT = 45678;
    private static final int PROGRESS_UPDATE = COUNT / 15;
    private static final int READERS = 17;
    private static final int WALKERS = 3;
    // Few partitions, so that a read overlaps several writes to its partition.
    private static final int PERMUTED_PARTITIONS = 5;

    @Test
    public void testConsistentAndAtomicUpdates() throws Exception
    {
        // Note: Intermittent failures of this test other than timeout should be treated as a bug.

        // Check that multi-row mutations are safe for concurrent readers,
        // and that content is atomically applied, i.e. that readers see either nothing from the update or all of it,
        // and consistent, i.e. that it is not possible to receive some newer updates while missing
        // older ones. (For example, if the sequence of additions is 3, 1, 5, without this requirement a reader
        // could see an enumeration which lists 3 and 5 but not 1.)
        testAtomicUpdates(3, true, true);
        // Note: using 3 per mutation, so that the first and second update fit in a sparse in-memory trie block.
    }

    @Test
    public void testConsistentUpdates() throws Exception
    {
        // Note: Intermittent failures of this test other than timeout should be treated as a bug.

        // Check that multi-row mutations are safe for concurrent readers,
        // and that content is consistent, i.e. that it is not possible to receive some newer updates while missing
        // older ones. (For example, if the sequence of additions is 3, 1, 5, without this requirement a reader
        // could see an enumeration which lists 3 and 5 but not 1.)
        testAtomicUpdates(3, false, true);
        // Note: using 3 per mutation, so that the first and second update fit in a sparse in-memory trie block.
    }

    @Test
    public void testAtomicUpdates() throws Exception
    {
        // Note: Intermittent failures of this test other than timeout should be treated as a bug.

        // Check that multi-row mutations are safe for concurrent readers,
        // and that content is atomically applied, i.e. that reader see either nothing from the update or all of it.
        testAtomicUpdates(3, true, false);
    }

    @Test
    public void testSafeUpdates() throws Exception
    {
        // Note: Intermittent failures of this test other than timeout should be treated as a bug.

        // Check that multi row mutations are safe for concurrent readers.
        testAtomicUpdates(3, false, false);
    }

    @Test
    public void testConsistentAndAtomicSinglePathUpdates() throws Exception
    {
        // Note: Intermittent failures of this test other than timeout should be treated as a bug.

        // Check that single row mutations are safe for concurrent readers,
        // and that content is atomically applied, i.e. that readers see either nothing from the update or all of it,
        // and consistent, i.e. that it is not possible to receive some newer updates while missing
        // older ones. (For example, if the sequence of additions is 3, 1, 5, without this requirement a reader
        // could see an enumeration which lists 3 and 5 but not 1.)
        testAtomicUpdates(1, true, true);
    }

    @Test
    public void testConsistentSinglePathUpdates() throws Exception
    {
        // Note: Intermittent failures of this test other than timeout should be treated as a bug.

        // Check that single row mutations are safe for concurrent readers,
        // and that content is consistent, i.e. that it is not possible to receive some newer updates while missing
        // older ones. (For example, if the sequence of additions is 3, 1, 5, without this requirement a reader
        // could see an enumeration which lists 3 and 5 but not 1.)
        testAtomicUpdates(1, false, true);
    }

    @Test
    public void testAtomicSinglePathUpdates() throws Exception
    {
        // Note: Intermittent failures of this test other than timeout should be treated as a bug.

        // When doing single path updates atomicity comes for free. This only checks that the branching checker is
        // not doing anything funny.
        testAtomicUpdates(1, true, false);
    }

    @Test
    public void testSafeSinglePathUpdates() throws Exception
    {
        // Check that single path updates without additional copying are safe for concurrent readers.
        testAtomicUpdates(1, true, false);
    }

    @Test
    public void testConsistentAndAtomicPermutedUpdates() throws Exception
    {
        // As testConsistentAndAtomicUpdates, with clustering keys written in random order, so that updates land both
        // behind and ahead of a reader's position in the partition.
        testAtomicUpdates(3, true, true, true);
    }

    @Test
    public void testConsistentPermutedSinglePathUpdates() throws Exception
    {
        testAtomicUpdates(1, false, true, true);
    }

    @Test
    public void testConsistentMapAndSetUpdates() throws Exception
    {
        // Update n puts m[perm(n)] = n, then adds perm(n) to st: a reader must see m[perm(i)] = i for i in 1..size of
        // m, and st must hold perm(i) for i in 1..size of st, which is the size of m or one less.
        testConcurrentUpdates("CREATE TABLE %s (pk bigint PRIMARY KEY, m map<int, int>, st set<int>)",
                              COUNT / 10,
                              (pk, n, perm) -> {
                                  execute("UPDATE " + table + " SET m[?] = ? WHERE pk = ?", perm[n], n, pk);
                                  execute("UPDATE " + table + " SET st = st + ? WHERE pk = ?", Collections.singleton(perm[n]), pk);
                              },
                              (location, results, perm) -> {
                                  for (var row : results)
                                  {
                                      Map<Integer, Integer> m = row.has("m") ? row.getMap("m", Int32Type.instance, Int32Type.instance) : Collections.emptyMap();
                                      Set<Integer> st = row.has("st") ? row.getSet("st", Int32Type.instance) : Collections.emptySet();
                                      Map<Integer, Integer> expectedMap = new HashMap<>();
                                      for (int i = 1; i <= m.size(); ++i)
                                          expectedMap.put(perm[i], i);
                                      Assert.assertEquals("Map" + location, expectedMap, m);
                                      Assert.assertTrue("Set size" + location, st.size() == m.size() || st.size() == m.size() - 1);
                                      Assert.assertEquals("Set" + location, IntStream.rangeClosed(1, st.size()).mapToObj(i -> perm[i]).collect(Collectors.toSet()), st);
                                  }
                              });
    }

    @Test
    public void testConsistentStaticAndRowUpdates() throws Exception
    {
        // Update n sets the static column to n and adds the row perm(n) in one batch: a reader must see as many rows
        // as the static value, with the values 1..s.
        testConcurrentUpdates("CREATE TABLE %s (pk bigint, ck int, s bigint static, v bigint, PRIMARY KEY (pk, ck))",
                              COUNT / 4,
                              (pk, n, perm) -> execute("BEGIN UNLOGGED BATCH\n" +
                                                       "UPDATE " + table + " SET s = ? WHERE pk = ?\n" +
                                                       "INSERT INTO " + table + " (pk, ck, v) VALUES (?, ?, ?)\n" +
                                                       "APPLY BATCH",
                                                       (long) n, pk, pk, perm[n], (long) n),
                              (location, results, perm) -> {
                                  long currentPk = -1;
                                  long s = 0;
                                  Set<Long> values = new HashSet<>();
                                  for (var row : results)
                                  {
                                      long pk = row.getLong("pk");
                                      if (pk != currentPk)
                                      {
                                          Assert.assertEquals("Values" + location, LongStream.rangeClosed(1, s).boxed().collect(Collectors.toSet()), values);
                                          currentPk = pk;
                                          s = row.getLong("s");
                                          values.clear();
                                      }
                                      Assert.assertEquals("Static value" + location, s, row.getLong("s"));
                                      values.add(row.getLong("v"));
                                  }
                                  Assert.assertEquals("Values" + location, LongStream.rangeClosed(1, s).boxed().collect(Collectors.toSet()), values);
                              });
    }

    public void testAtomicUpdates(int PER_MUTATION,
                                  boolean checkAtomicity,
                                  boolean checkSequence)
    throws Exception
    {
        testAtomicUpdates(PER_MUTATION, checkAtomicity, checkSequence, false);
    }

    public void testAtomicUpdates(int PER_MUTATION,
                                  boolean checkAtomicity,
                                  boolean checkSequence,
                                  boolean permute)
    throws Exception
    {
        Assume.assumeFalse("Cannot use skiplist_sharded in CC4 compatibility mode.",
                           DatabaseDescriptor.getStorageCompatibilityMode().isBefore(5) && memtableClass.contains("sharded"));
        keyspace = createKeyspace("CREATE KEYSPACE %s with replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 } and durable_writes = false");
        table = createTable(keyspace, "CREATE TABLE %s ( pk bigint, ck bigint, value bigint, seq bigint, PRIMARY KEY(pk, ck))" +
                                      " with compression = {'enabled': false}" +
                                      " and memtable = '" + memtableClass + "'" +
                                      " and compaction = { 'class': 'UnifiedCompactionStrategy', 'min_sstable_size_in_mb': '1' }"); // to trigger splitting of sstables, STAR-1826
        execute("use " + keyspace + ';');

        cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
        cfs.disableAutoCompaction();
        cfs.forceBlockingFlush(UNIT_TESTS);

        int ckCount = COUNT;
        int pkCount = permute ? PERMUTED_PARTITIONS : Math.min(100, COUNT / 10);  // to guarantee repetition

        String ws;
        if (PER_MUTATION == 1)
            ws = "INSERT INTO " + table + "(pk,ck,value,seq) VALUES (?,?,?,?)";
        else
        {
            ws = "BEGIN UNLOGGED BATCH\n";
            for (int i = 0; i < PER_MUTATION; ++i)
                ws += "INSERT INTO " + table + "(pk,ck,value,seq) VALUES (?,?,?,?)\n";
            ws += "APPLY BATCH";
        }
        String writeStatement = ws;
        int[] perm = randomPermutation(COUNT / pkCount + PER_MUTATION);

        /*
         * Adds COUNT partitions each with perPartition separate clusterings, where the sum of the values
         * of all clusterings is 0.
         * If the sum for any walk covering whole partitions is non-zero, we have had non-atomic updates.
         */

        ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        List<Thread> threads = new ArrayList<Thread>();
        AtomicBoolean writeCompleted = new AtomicBoolean(false);
        AtomicInteger writeProgress = new AtomicInteger(0);

        for (int i = 0; i < WALKERS; ++i)
            threads.add(new Thread()
            {
                public void run()
                {
                    try
                    {
                        while (!writeCompleted.get())
                        {
                            int min = writeProgress.get();
                            var results = execute("SELECT * FROM " + table);
                            checkEntries("", min, checkAtomicity, checkSequence, PER_MUTATION, results);
                        }
                    }
                    catch (Throwable t)
                    {
                        t.printStackTrace();
                        errors.add(t);
                    }
                }
            });

        for (int i = 0; i < READERS; ++i)
        {
            threads.add(new Thread()
            {
                public void run()
                {
                    try
                    {
                        // await at least one ready partition
                        while (writeProgress.get() == 0) {}

                        Random r = ThreadLocalRandom.current();
                        while (!writeCompleted.get())
                        {
                            long pk = r.nextInt(pkCount);
                            int min = writeProgress.get() / (pkCount * PER_MUTATION) * PER_MUTATION;
                            var results = execute("SELECT * FROM " + table + " WHERE pk = ?", pk);
                            checkEntries(" in partition " + pk, min, checkAtomicity, checkSequence, PER_MUTATION, results);
                        }
                    }
                    catch (Throwable t)
                    {
                        t.printStackTrace();
                        errors.add(t);
                    }
                }
            });
        }

        threads.add(new Thread()
        {
            public void run()
            {
                try
                {
                    int lastUpdate = 0;
                    Object[] values = new Object[PER_MUTATION * 4];

                    for (int i = 0; i < COUNT; i += PER_MUTATION)
                    {
                        long pk = (i / PER_MUTATION) % pkCount;
                        int vidx = 0;
                        for (int j = 0; j < PER_MUTATION; ++j)
                        {

                            long value = j == 0 ? -PER_MUTATION + 1 : 1;
                            long seq = (i / PER_MUTATION / pkCount) * PER_MUTATION + j;
                            long ck = permute ? perm[(int) seq] : i + j;
                            values[vidx++] = pk;
                            values[vidx++] = ck;
                            values[vidx++] = value;
                            values[vidx++] = seq;
                        }
                        execute(writeStatement, values);

                        if (i >= pkCount * PER_MUTATION && i - lastUpdate >= PROGRESS_UPDATE)
                        {
                            writeProgress.set(i);
                            lastUpdate = i;
                        }
                    }
                }
                catch (Throwable t)
                {
                    t.printStackTrace();
                    errors.add(t);
                }
                finally
                {
                    writeCompleted.set(true);
                }
            }
        });

        for (Thread t : threads)
            t.start();

        for (Thread t : threads)
            t.join();

        if (!errors.isEmpty())
            Assert.fail("Got errors:\n" + errors);
    }

    interface PartitionWriter
    {
        void write(long pk, int n, int[] perm) throws Throwable;
    }

    interface ResultChecker
    {
        void check(String location, UntypedResultSet results, int[] perm);
    }

    /// Writes updates 1..count / PERMUTED_PARTITIONS to each partition in turn with `writer`, while readers check
    /// single partitions and walkers the whole table with `checker`.
    private void testConcurrentUpdates(String schema, int count, PartitionWriter writer, ResultChecker checker) throws Exception
    {
        Assume.assumeFalse("Cannot use skiplist_sharded in CC4 compatibility mode.",
                           DatabaseDescriptor.getStorageCompatibilityMode().isBefore(5) && memtableClass.contains("sharded"));
        keyspace = createKeyspace("CREATE KEYSPACE %s with replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 1 } and durable_writes = false");
        table = createTable(keyspace, schema + " with memtable = '" + memtableClass + "'");
        execute("use " + keyspace + ';');
        cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
        cfs.disableAutoCompaction();

        int pkCount = PERMUTED_PARTITIONS;
        int perPartition = count / pkCount;
        int[] perm = randomPermutation(perPartition + 1);

        ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        List<Thread> threads = new ArrayList<>();
        AtomicBoolean writeCompleted = new AtomicBoolean(false);

        for (int i = 0; i < WALKERS + READERS; ++i)
        {
            boolean walker = i < WALKERS;
            threads.add(new Thread(() -> {
                try
                {
                    Random r = ThreadLocalRandom.current();
                    while (!writeCompleted.get())
                    {
                        if (walker)
                            checker.check("", execute("SELECT * FROM " + table), perm);
                        else
                        {
                            long pk = r.nextInt(pkCount);
                            checker.check(" in partition " + pk, execute("SELECT * FROM " + table + " WHERE pk = ?", pk), perm);
                        }
                    }
                }
                catch (Throwable t)
                {
                    t.printStackTrace();
                    errors.add(t);
                }
            }));
        }

        threads.add(new Thread(() -> {
            try
            {
                for (int n = 1; n <= perPartition; ++n)
                    for (long pk = 0; pk < pkCount; ++pk)
                        writer.write(pk, n, perm);
            }
            catch (Throwable t)
            {
                t.printStackTrace();
                errors.add(t);
            }
            finally
            {
                writeCompleted.set(true);
            }
        }));

        for (Thread t : threads)
            t.start();

        for (Thread t : threads)
            t.join();

        if (!errors.isEmpty())
            Assert.fail("Got errors:\n" + errors);
    }

    private static int[] randomPermutation(int size)
    {
        List<Integer> values = IntStream.range(0, size).boxed().collect(Collectors.toList());
        Collections.shuffle(values);
        return values.stream().mapToInt(Integer::intValue).toArray();
    }

    public void checkEntries(String location,
                             int min,
                             boolean checkAtomicity,
                             boolean checkConsecutiveIds,
                             int PER_MUTATION,
                             UntypedResultSet entries)
    {
        long sum = 0;
        int count = 0;
        long idSum = 0;
        long idMax = 0;
        int currentPk = -1;
        for (var en : entries)
        {
            long pk = en.getLong("pk");
            if (pk != currentPk)
            {
                currentPk = (int) pk;
                idMax = idSum = sum = 0;
            }
            ++count;
            sum += en.getLong("value");
            long seq = en.getLong("seq");
            idSum += seq;
            if (seq > idMax)
                idMax = seq;
        }

        Assert.assertTrue("Values" + location + " should be at least " + min + ", got " + count, min <= count);

        if (checkAtomicity)
        {
            // If mutations apply atomically, the row count is always a multiple of the mutation size...
            Assert.assertTrue("Values" + location + " should be a multiple of " + PER_MUTATION + ", got " + count, count % PER_MUTATION == 0);
            // ... and the sum of the values is 0 (as the sum for each individual mutation is 0).
            Assert.assertEquals("Value sum" + location, 0, sum);
        }

        if (checkConsecutiveIds)
        {
            // If mutations apply consistently for the partition, for any row we see we have to have seen all rows that
            // were applied before that. In other words, the id sum should be the sum of the integers from 1 to the
            // highest id seen in the partition.
            Assert.assertEquals("Id sum" + location, idMax * (idMax + 1) / 2, idSum);
        }
    }
}
