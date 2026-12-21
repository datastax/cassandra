/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.cassandra.index.sai.functional;

import java.io.IOException;

import org.junit.After;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.kdtree.NumericIndexWriter;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class FlushingTest extends SAITester
{
    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testFlushingLargeStaleMemtableIndex() throws Throwable
    {
        createTable(CREATE_TABLE_TEMPLATE);
        createIndex(String.format(CREATE_INDEX_TEMPLATE, "v1"));

        // BDKWriter#valueCount is updated when leaf values are written at BKDWriter#writeLeakBlock on every
        // BKDWriter#DEFAULT_MAX_POINTS_IN_LEAF_NODE (1024) number of points, see LUCENE-8765
        int overwrites = NumericIndexWriter.MAX_POINTS_IN_LEAF_NODE + 1;
        for (int j = 0; j < overwrites; j++)
        {
            execute("INSERT INTO %s (id1, v1) VALUES ('1', ?)", j);
        }

        flush();

        ResultSet rows = executeNet("SELECT id1 FROM %s WHERE v1>=0");
        assertEquals(1, rows.all().size());

        assertIndexFilesInToc(indexFiles());
    }

    @Test
    public void testFlushingOverwriteDelete() throws Throwable
    {
        createTable(CREATE_TABLE_TEMPLATE);
        IndexContext numericIndexContext = createIndexContext(createIndex(String.format(CREATE_INDEX_TEMPLATE, "v1")), Int32Type.instance);

        int sstables = 3;
        for (int j = 0; j < sstables; j++)
        {
            execute("INSERT INTO %s (id1, v1) VALUES (?, 1)", Integer.toString(j));
            execute("DELETE FROM %s WHERE id1 = ?", Integer.toString(j));
            flush();
        }

        assertIndexFilesInToc(indexFiles());

        ResultSet rows = executeNet("SELECT id1 FROM %s WHERE v1 >= 0");
        assertEquals(0, rows.all().size());
        verifyIndexFiles(numericIndexContext, null, sstables, 0, 0, sstables, 0);
        verifySSTableIndexes(numericIndexContext.getIndexName(), sstables, sstables);

        compact();
        waitForAssert(() -> verifyIndexFiles(numericIndexContext, null, 1, 0, 0, 1, 0));

        rows = executeNet("SELECT id1 FROM %s WHERE v1 >= 0");
        assertEquals(0, rows.all().size());
        verifySSTableIndexes(numericIndexContext.getIndexName(), 1, 1);

        assertIndexFilesInToc(indexFiles());
    }

    @Test
    public void testMemtableIndexFlushFailure() throws Throwable
    {
        Injection failMemtableComplete = Injections.newCustom("FailMemtableIndexWriterComplete")
                                                   .add(InvokePointBuilder.newInvokePoint()
                                                                          .onClass("org.apache.cassandra.index.sai.disk.v1.MemtableIndexWriter")
                                                                          .onMethod("complete", "com.google.common.base.Stopwatch")
                                                   )
                                                   .add(ActionBuilder.newActionBuilder().actions()
                                                                     .doThrow(java.io.IOException.class, Expression.quote("Byteman-injected fault in MemtableIndexWriter.complete"))
                                                   )
                                                   .build();
        Injections.inject(failMemtableComplete);

        createTable(CREATE_TABLE_TEMPLATE);
        String indexName = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v1"));

        String pkValue = "key_bm_flush_fail";
        int indexedValue = 456;

        execute("INSERT INTO %s (id1, v1) VALUES (?, ?)", pkValue, indexedValue);

        CommitLog.instance.sync(true);
        long oldCommitLogSize = CommitLog.instance.getActiveContentSize();

        // The Byteman rule will cause the SAI part of the flush to fail
        assertThrows(RuntimeException.class, this::flush);

        // Assert that the index is still queryable for the inserted data despite the injected fault.
        assertEquals(0, getNotQueryableIndexes().size());
        ResultSet indexQueryResults = executeNet("SELECT id1 FROM %s WHERE v1 = ?", indexedValue);
        assertEquals("The index should be still usable despite flush failure", 1, indexQueryResults.all().size());

        // Assert that the table is still queryable by primary key.
        ResultSet pkQueryResults = executeNet("SELECT v1 FROM %s WHERE id1 = ?", pkValue);
        assertEquals("The table should still be queryable by primary key", 1, pkQueryResults.all().size());

        // Make sure no sstable has been created:
        assertEquals(0, getCurrentColumnFamilyStore().getLiveSSTables().size());
        verifySSTableIndexes(indexName, 0, 0);
        assertEquals(oldCommitLogSize, CommitLog.instance.getActiveContentSize());
    }

    @Test
    public void testFlushAfterVersionUpgrade() throws IOException
    {
        testFlushAfterVersionChange(Version.EB, Version.GA);
    }

    @Test
    public void testFlushAfterVersionDowngrade() throws IOException
    {
        testFlushAfterVersionChange(Version.GA, Version.EB);
    }

    @Test
    public void testVectorFlushAfterSelectingVersionWithoutVectors()
    {
        SAIUtil.setCurrentVersion(Version.EC);
        String nullVectorsOnly = createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v vector<float, 2>)");
        String nullVectorsIndex = createIndex("CREATE INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, n) VALUES (0, 0)");
        String withVector = createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v vector<float, 2>)");
        createIndex("CREATE INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v) VALUES (0, [1, 0])");

        // The selector changes to a version without vector support while the indexes keep the version they were
        // loaded with. The tables have no complete SAI components, so they write the latest version.
        SAIUtil.setVersionSelector(keyspace -> Version.BA);
        for (String table : new String[]{ nullVectorsOnly, withVector })
        {
            flush(KEYSPACE, table);
            assertEquals(1, getColumnFamilyStore(KEYSPACE, table).getLiveSSTables().size());
            verifySAIVersionInUse(KEYSPACE, table, Version.LATEST);
        }
        ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, nullVectorsOnly);
        IndexContext context = getIndexContext(KEYSPACE, nullVectorsOnly, nullVectorsIndex);
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertTrue(loadDescriptor(sstable, cfs).perIndexComponents(context).isComplete());
        assertEmpty(execute("SELECT k FROM " + KEYSPACE + '.' + nullVectorsOnly + " ORDER BY v ANN OF [1, 0] LIMIT 1"));
        assertRows(execute("SELECT k FROM %s ORDER BY v ANN OF [1, 0] LIMIT 1"), row(0));
    }

    private void testFlushAfterVersionChange(Version initial, Version updated) throws IOException
    {
        SAIUtil.setCurrentVersion(initial);

        createTable("CREATE TABLE %s (k int, c int, n int, s text, t text, v vector<float, 2>, u int, PRIMARY KEY (k, c))");
        createIndex("CREATE INDEX ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE INDEX ON %s(u) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, c, n, s, t, v) VALUES (0, 0, 0, 'a', 'the quick fox', [1, 0])");
        execute("INSERT INTO %s (k, c, n, s, t, v) VALUES (0, 1, 1, 'b', 'the lazy dog', [0, 1])");
        execute("INSERT INTO %s (k, c, n, s, t, v) VALUES (1, 0, 0, 'a', 'a fox and a dog', [1, 1])");

        // The selector changes while the indexes keep the version they were loaded with.
        SAIUtil.setVersionSelector(keyspace -> updated);
        flush();

        assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE n = 0"), row(0, 0), row(1, 0));
        assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE s = 'a'"), row(0, 0), row(1, 0));
        assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE t = 'fox'"), row(0, 0), row(1, 0));
        assertRowsIgnoringOrder(execute("SELECT k, c FROM %s WHERE t = 'dog'"), row(0, 1), row(1, 0));
        assertRows(execute("SELECT k, c FROM %s ORDER BY v ANN OF [0, 1] LIMIT 1"), row(0, 1));
        assertEmpty(execute("SELECT k, c FROM %s WHERE u = 0"));
        assertIndexFilesInToc(indexFiles());
    }
}
