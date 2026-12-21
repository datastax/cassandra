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

package org.apache.cassandra.index.sai.cql;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.junit.Assert.assertEquals;

/**
 * Key restricted ANN searches of a vector memtable index, which use the keys the index knows to have a vector.
 */
public class VectorMemtableKeyRestrictedSearchTest extends SAITester
{
    @Test
    public void testBruteForceDuringWrites() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, ck int, v vector<float, 2>, PRIMARY KEY (k, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        for (int ck = 0; ck < 10; ck++)
            execute("INSERT INTO %s (k, ck, v) VALUES (1, ?, ?)", ck, vector(1f, ck / 10f));

        // the search stops at its first scored key
        Injections.Barrier barrier = Injections.newBarrier("first_score", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint()
                                                                      .onClass(VectorMemtableIndex.class)
                                                                      .onMethod("scoreKey")
                                                                      .atEntry())
                                               .build();
        Injections.inject(barrier);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<UntypedResultSet> result = executor.submit(() -> execute("SELECT ck FROM %s WHERE k = 1 ORDER BY v ANN OF [1, 0] LIMIT 3"));

            // a key is added to the range while it is scored
            waitForAssert(() -> assertEquals(1, barrier.getCount()));
            execute("INSERT INTO %s (k, ck, v) VALUES (1, 10, ?)", vector(1f, 1f));
            barrier.countDown();

            assertRows(result.get(), row(0), row(1), row(2));
        }
        finally
        {
            while (barrier.getCount() > 0)
                barrier.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testRowThatGetsItsVectorByUpdate()
    {
        for (String memtable : new String[]{ "trie", "skiplist" })
        {
            createTable("CREATE TABLE %s (k int, ck int, v vector<float, 2>, PRIMARY KEY (k, ck)) WITH memtable = '" + memtable + "'");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
            // rows without a vector: inserted without one, with one set to null, and written again after a deletion
            execute("INSERT INTO %s (k, ck) VALUES (0, 0)");
            execute("INSERT INTO %s (k, ck, v) VALUES (1, 0, [1.0, 1.0])");
            execute("UPDATE %s SET v = null WHERE k = 1 AND ck = 0");
            execute("INSERT INTO %s (k, ck, v) VALUES (2, 0, [1.0, 1.0])");
            execute("DELETE FROM %s WHERE k = 2 AND ck = 0");
            execute("INSERT INTO %s (k, ck) VALUES (2, 0)");

            for (int k = 0; k < 3; k++)
            {
                execute("UPDATE %s SET v = [2.0, 2.0] WHERE k = ? AND ck = 0", k);
                assertRows(execute("SELECT ck FROM %s WHERE k = ? ORDER BY v ANN OF [2.0, 2.0] LIMIT 1", k), row(0));
            }
        }
    }
}
