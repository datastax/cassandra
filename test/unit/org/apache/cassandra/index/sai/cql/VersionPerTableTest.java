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

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.MemtableIndexWriter;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Tests that a table whose SAI indexes the configured version can't write uses the newest version of its SAI
 * components, or {@link Version#LATEST} if it has none.
 */
public class VersionPerTableTest extends VectorTester
{
    private static final String[] PLANS = { "",
                                            " WITH optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}",
                                            " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}" };
    private static final String FILTERED_BM25 = "SELECT ck FROM %s WHERE n = 1 ORDER BY body BM25 OF 'apple' LIMIT 1";
    private static final String EMPTY_FILTERED_BM25 = "SELECT ck FROM %s WHERE n = 2 ORDER BY body BM25 OF 'apple' LIMIT 1";

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testVectorTableKeepsLatestVersionAfterSettingOlderVersion()
    {
        testVectorTableKeepsVersionAfterSettingOlderVersion(Version.LATEST);
    }

    @Test
    public void testVectorTableKeepsNewestVersionOfItsComponents()
    {
        testVectorTableKeepsVersionAfterSettingOlderVersion(Version.FB);
    }

    private void testVectorTableKeepsVersionAfterSettingOlderVersion(Version version)
    {
        SAIUtil.setCurrentVersion(version);
        String otherTable = createTable("CREATE TABLE %s (k int PRIMARY KEY, n int)");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v vector<float, 2>)");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (k, n, v) VALUES (0, 0, [1.0, 2.0])");
        execute("INSERT INTO %s (k, n, v) VALUES (1, 1, [2.0, 3.0])");
        flush();

        setVersion(Version.AA);
        execute("INSERT INTO %s (k, n, v) VALUES (2, 0, [3.0, 4.0])");
        execute("INSERT INTO %s (k, n, v) VALUES (3, 1, [4.0, 5.0])");
        flush();
        verifySAIVersionInUse(version);

        compact();
        simulateNodeRestart();
        verifySAIVersionInUse(version);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY v ANN OF [2.5, 3.5] LIMIT 2"), row(1), row(2));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE n = 0"), row(0), row(2));

        execute("INSERT INTO " + KEYSPACE + '.' + otherTable + " (k, n) VALUES (0, 0)");
        flush(KEYSPACE, otherTable);
        verifySAIVersionInUse(KEYSPACE, otherTable, Version.AA);
    }

    @Test
    public void testCompactionWithSeveralOutputs()
    {
        SAIUtil.setCurrentVersion(Version.FB);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v vector<float, 2>) WITH compaction = " +
                    "{'class': 'UnifiedCompactionStrategy', 'base_shard_count': 4, 'min_sstable_size': '0B', " +
                    "'parallelize_output_shards': 'false'}");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        int rows = 40;
        Object[][] odd = new Object[rows / 2][];
        for (int k = 0; k < rows; k++)
        {
            execute("INSERT INTO %s (k, n, v) VALUES (?, ?, [" + k + ", " + (k + 1) + "])", k, k % 2);
            if (k % 2 == 1)
                odd[k / 2] = row(k);
            if (k == rows / 2)
                flush();
        }
        flush();

        setVersion(Version.AA);
        compact();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSizeGreaterThan(2);
        verifySAIVersionInUse(Version.FB);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE n = 1"), odd);
        setMaxBruteForceRows(rows);
        assertRows(execute("SELECT k FROM %s WHERE n = 1 ORDER BY v ANN OF [0, 1] LIMIT 3" + PLANS[2]), row(1), row(3), row(5));
    }

    @Test
    public void testSSTableWithoutComponentsBuiltInTableVersion()
    {
        SAIUtil.setCurrentVersion(Version.FB);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>)");
        String index = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        disableCompaction();
        execute("INSERT INTO %s (k, v) VALUES (0, [1.0, 2.0])");
        flush();
        execute("INSERT INTO %s (k, v) VALUES (1, [2.0, 3.0])");
        flush();

        // the SAI files of one sstable are lost, and built again on restart
        setVersion(Version.AA);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
        IndexDescriptor descriptor = loadDescriptor(sstable, cfs);
        descriptor.perSSTableComponents().all().forEach(component -> component.file().delete());
        descriptor.perIndexComponents(getIndexContext(index)).all().forEach(component -> component.file().delete());
        simulateNodeRestart();

        execute("INSERT INTO %s (k, v) VALUES (2, [3.0, 4.0])");
        flush();
        verifySAIVersionInUse(Version.FB);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY v ANN OF [2.5, 3.5] LIMIT 3"), row(0), row(1), row(2));
    }

    @Test
    public void testClientCreatingVectorIndexUnderOlderVersion() throws Throwable
    {
        requireNetwork();
        for (Version version : new Version[]{ Version.AA, Version.BA })
        {
            setVersion(version);
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>, w vector<float, 2>)");
            assertClientVectorIndexRefused("v", version);
            execute("INSERT INTO %s (k, v, w) VALUES (0, [1.0, 2.0], [1.0, 2.0])");
            assertClientVectorIndexRefused("v", version);
            flush();
            assertClientVectorIndexRefused("v", version);

            // an existing vector index keeps working and allows other schema changes, but not another vector index
            setVersion(Version.LATEST);
            executeNet("CREATE INDEX ON %s(v) USING 'sai'");
            waitForTableIndexesQueryable();
            setVersion(version);
            executeNet("CREATE INDEX IF NOT EXISTS ON %s(v) USING 'sai'");
            executeNet("ALTER TABLE %s ADD n int");
            executeNet("CREATE INDEX ON %s(n) USING 'sai'");
            waitForTableIndexesQueryable();
            assertRows(execute("SELECT k FROM %s ORDER BY v ANN OF [1.0, 2.0] LIMIT 1"), row(0));
            assertClientVectorIndexRefused("w", version);
        }
    }

    private void assertClientVectorIndexRefused(String column, Version version)
    {
        assertThatThrownBy(() -> executeNet("CREATE INDEX ON %s(" + column + ") USING 'sai'"))
        .hasMessageContaining("The configured on-disk format version " + version + " does not support vector indexes");
    }

    @Test
    public void testVectorIndexCreatedAndDroppedUnderOlderVersion()
    {
        SAIUtil.setCurrentVersion(Version.AA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v vector<float, 2>)");
        execute("INSERT INTO %s (k, n, v) VALUES (0, 0, [1.0, 2.0])");
        execute("INSERT INTO %s (k, n, v) VALUES (1, 1, [2.0, 3.0])");

        // the table has no SAI components on disk yet, so the vector index moves it to the latest version, which the
        // index created next uses too
        String vectorIndex = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        execute("INSERT INTO %s (k, n, v) VALUES (2, 0, [3.0, 4.0])");
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE n = 0"), row(0), row(2));
        flush();
        verifySAIVersionInUse(Version.LATEST);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s ORDER BY v ANN OF [2.5, 3.5] LIMIT 2"), row(1), row(2));
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE n = 0"), row(0), row(2));

        dropIndex("DROP INDEX %s." + vectorIndex);
        execute("INSERT INTO %s (k, n, v) VALUES (3, 0, [4.0, 5.0])");
        flush();
        verifySAIVersionInUse(Version.LATEST, Version.AA);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE n = 0"), row(0), row(2), row(3));
    }

    @Test
    public void testFlushWhileDroppingVectorIndex() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.AA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v vector<float, 2>)");
        String vectorIndex = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        execute("INSERT INTO %s (k, n, v) VALUES (0, 0, [1.0, 2.0])");
        flush();

        // the table metadata loses the vector index before the index manager removes it
        Injections.Barrier indexReload = Injections.newBarrier("index_reload_during_drop", 2, false)
                                                   .add(InvokePointBuilder.newInvokePoint()
                                                                          .onClass(SecondaryIndexManager.class)
                                                                          .onMethod("reload")
                                                                          .atEntry())
                                                   .build();
        Injections.inject(indexReload);
        CompletableFuture<Void> drop = CompletableFuture.runAsync(() -> dropIndex("DROP INDEX %s." + vectorIndex));
        try
        {
            long heldSince = awaitHeld(indexReload, drop);
            execute("INSERT INTO %s (k, n, v) VALUES (1, 0, [2.0, 3.0])");
            flush();
            assertStillHeld(heldSince, drop);
        }
        finally
        {
            indexReload.countDown();
            indexReload.disable();
            drop.get(1, TimeUnit.MINUTES);
        }

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE n = 0"), row(0), row(1));
    }

    @Test
    public void testScalarIndexesOfDifferentVersions() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.AA);
        createTable("CREATE TABLE %s (pk int, ck int, n int, m int, v vector<float, 2>, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        execute("INSERT INTO %s (pk, ck, n, m) VALUES (0, 0, 1, 0)");
        execute("INSERT INTO %s (pk, ck, n, m) VALUES (0, 1, 1, 1)");
        flush();

        // the table writes the latest version from its next memtable on, while its aa sstables keep their version
        setVersion(Version.LATEST);
        createIndex("CREATE INDEX ON %s(m) USING 'sai'");
        execute("INSERT INTO %s (pk, ck, n, m) VALUES (0, 2, 0, 1)");
        execute("INSERT INTO %s (pk, ck, n, m) VALUES (0, 3, 1, 1)");
        assertScalarRows();
        flush();
        assertScalarRows();
        upgradeSSTables();
        verifySAIVersionInUse(Version.LATEST);
        assertScalarRows();

        // with all the sstables upgraded, a vector index can be created without a restart
        createIndex("CREATE INDEX ON %s(v) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        execute("INSERT INTO %s (pk, ck, n, m, v) VALUES (1, 0, 1, 1, [9, 9])");
        execute("INSERT INTO %s (pk, ck, n, m, v) VALUES (1, 1, 1, 1, [1, 1])");
        beforeAndAfterFlush(() -> assertFilteredAnn("WHERE n = 1 AND m = 1", row(1, 1)));
    }

    @Test
    public void testVectorIndexAtConstantPartitionAwareVersion() throws Throwable
    {
        testVectorIndexNextToIndexOfOtherVersion(Version.AA, Version.AA);
    }

    @Test
    public void testVectorIndexAtConstantLatestVersion() throws Throwable
    {
        testVectorIndexNextToIndexOfOtherVersion(Version.LATEST, Version.LATEST);
    }

    @Test
    public void testVectorIndexAfterRuntimeChangeFromPartitionAwareVersion() throws Throwable
    {
        testVectorIndexNextToIndexOfOtherVersion(Version.AA, Version.LATEST);
    }

    private void testVectorIndexNextToIndexOfOtherVersion(Version initial, Version selected) throws Throwable
    {
        SAIUtil.setCurrentVersion(initial);
        createTable("CREATE TABLE %s (pk int, ck int, n int, v vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        setVersion(selected);
        createIndex("CREATE INDEX ON %s(v) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        execute("INSERT INTO %s (pk, ck, n, v) VALUES (0, 0, 1, [9, 9])");
        execute("INSERT INTO %s (pk, ck, n, v) VALUES (0, 1, 1, [1, 1])");
        beforeAndAfterFlush(() -> assertFilteredAnn("WHERE n = 1", row(0, 1)));
    }

    @Test
    public void testRuntimeVersionChanges() throws Throwable
    {
        // from ed, the first version with the total terms count that BM25 scores use
        for (Version version : Version.ALL)
        {
            if (version.onOrAfter(Version.ED))
                testRuntimeVersionChanges(version);
        }
    }

    private void testRuntimeVersionChanges(Version upgraded) throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.DB);
        createTable("CREATE TABLE %s (pk int, ck int, n int, body text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (pk, ck, n, body) VALUES (0, 0, 1, 'apple extra words')");
        flush();

        // BM25 is refused while an sstable has components older than ec
        setVersion(upgraded);
        execute("INSERT INTO %s (pk, ck, n, body) VALUES (0, 1, 1, 'apple')");
        assertScoredQueriesRefused();
        flush();
        verifySAIVersionInUse(Version.DB, upgraded);

        // and while the analyzed index has a memtable older than ec, even with all sstables upgraded
        setVersion(Version.DB);
        execute("INSERT INTO %s (pk, ck, body) VALUES (0, 2, 'apple pie')");
        setVersion(upgraded);
        upgradeSSTables();
        verifySAIVersionInUse(upgraded);
        assertScoredQueriesRefused();
        flush();

        // a memtable with aa makes queries read partitions, and refuses scored queries
        setVersion(Version.AA);
        execute("INSERT INTO %s (pk, ck, n) VALUES (0, 3, 1)");
        setVersion(upgraded);
        upgradeSSTables();
        verifySAIVersionInUse(upgraded);
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE n = 1"), row(0), row(1), row(3));
        assertScoredQueriesRefused();
        flush();
        upgradeSSTables();
        verifySAIVersionInUse(upgraded);
        for (String plan : PLANS)
            assertRows(execute(FILTERED_BM25 + plan), row(1));

        setVersion(Version.AA);
        execute("INSERT INTO %s (pk, ck, n, body) VALUES (0, 4, 1, 'apple tart')");
        flush();
        verifySAIVersionInUse(upgraded, Version.AA);
        compact();
        verifySAIVersionInUse(Version.AA);
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE n = 1"), row(0), row(1), row(3), row(4));
    }

    @Test
    public void testOrderByAfterRuntimeChangeToPartitionAwareVersion()
    {
        SAIUtil.setCurrentVersion(Version.LATEST);
        createTable("CREATE TABLE %s (pk int, ck int, v ascii, n int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        execute("INSERT INTO %s (pk, ck, v, n) VALUES (0, 0, 'z', 1)");
        execute("INSERT INTO %s (pk, ck, v, n) VALUES (0, 1, 'a', 1)");
        flush();

        // the table takes aa while its only index files are in the latest version
        setVersion(Version.AA);
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        verifySAIVersionInUse(Version.LATEST);
        assertRows(execute("SELECT ck, v FROM %s ORDER BY v ASC LIMIT 1"), row(1, "a"));
    }

    @Test
    public void testWriteAfterPlanningQueryOfEmptyTable() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.AA);
        createTable("CREATE TABLE %s (pk int, ck int, n int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");

        // the query is planned on the empty table, then reads rows written before it reads the indexes, whose keys
        // have no clustering in the partition-aware version aa only
        Injections.Barrier search = Injections.newBarrier("sai_search", 2, false)
                                              .add(InvokePointBuilder.newInvokePoint()
                                                                     .onClass(StorageAttachedIndexSearcher.class)
                                                                     .onMethod("search")
                                                                     .atEntry())
                                              .build();
        Injections.inject(search);
        CompletableFuture<UntypedResultSet> read = CompletableFuture.supplyAsync(() -> execute("SELECT ck FROM %s WHERE n = 1"));
        try
        {
            long heldSince = awaitHeld(search, read);
            execute("INSERT INTO %s (pk, ck, n) VALUES (0, 0, 1)");
            execute("INSERT INTO %s (pk, ck, n) VALUES (0, 1, 1)");
            assertStillHeld(heldSince, read);
        }
        finally
        {
            search.countDown();
            search.disable();
        }
        assertRowsIgnoringOrder(read.get(1, TimeUnit.MINUTES), row(0), row(1));
    }

    @Test
    public void testAnalyzedFlushWhileVersionChanges() throws Throwable
    {
        testAnalyzedFlushWhileVersionChanges(Version.AA, Version.LATEST);
        testAnalyzedFlushWhileVersionChanges(Version.LATEST, Version.DB);
    }

    // The next memtable takes another version, across ec, while a memtable index is flushed at its own version
    private void testAnalyzedFlushWhileVersionChanges(Version initial, Version changed) throws Throwable
    {
        setVersion(initial);
        createTable("CREATE TABLE %s (pk int, ck int, body text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        int partitions = 50;
        Object[][] apple = new Object[partitions][];
        Object[][] cherry = new Object[partitions][];
        for (int k = 0; k < partitions; k++)
        {
            execute("INSERT INTO %s (pk, ck, body) VALUES (?, 0, 'apple apple banana')", k);
            execute("INSERT INTO %s (pk, ck, body) VALUES (?, 1, 'cherry')", k);
            apple[k] = row(k, 0);
            cherry[k] = row(k, 1);
        }

        Injections.Barrier complete = Injections.newBarrier("memtable_index_writer_complete_" + initial, 2, false)
                                                .add(InvokePointBuilder.newInvokePoint()
                                                                       .onClass(MemtableIndexWriter.class)
                                                                       .onMethod("complete")
                                                                       .atEntry())
                                                .build();
        Injections.inject(complete);
        CompletableFuture<Void> flush = CompletableFuture.runAsync(this::flush);
        try
        {
            long heldSince = awaitHeld(complete, flush);
            setVersion(changed);
            execute("INSERT INTO %s (pk, ck, body) VALUES (?, 0, 'durian')", partitions);
            assertStillHeld(heldSince, flush);
        }
        finally
        {
            complete.countDown();
            complete.disable();
            flush.get(1, TimeUnit.MINUTES);
        }

        verifySAIVersionInUse(initial);
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE body : 'apple'"), apple);
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE body : 'cherry'"), cherry);
    }

    @Test
    public void testIndexCreatedAfterDroppingVectorIndex() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.AA);
        createTable("CREATE TABLE %s (pk int, ck int, n int, body text, v vector<float, 2>, PRIMARY KEY (pk, ck))");
        String vectorIndex = createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        String bodyIndex = createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        dropIndex("DROP INDEX %s." + vectorIndex);

        // without the vector index, the table writes aa again, which doesn't support BM25
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        execute("INSERT INTO %s (pk, ck, n, body) VALUES (0, 0, 1, 'apple extra words')");
        execute("INSERT INTO %s (pk, ck, n, body) VALUES (0, 1, 1, 'apple')");
        beforeAndAfterFlush(() -> {
            for (String plan : PLANS)
                assertThatThrownBy(() -> execute(FILTERED_BM25 + plan))
                .hasMessageContaining(String.format(QueryController.INDEX_VERSION_DOES_NOT_SUPPORT_BM25, bodyIndex));
        });
        verifySAIVersionInUse(Version.AA);
    }

    private void assertFilteredAnn(String where, Object[] expected)
    {
        for (String plan : PLANS)
            assertRows(execute("SELECT pk, ck FROM %s " + where + " ORDER BY v ANN OF [1, 1] LIMIT 1" + plan), expected);
    }

    private void assertScoredQueriesRefused()
    {
        for (String plan : PLANS)
        {
            assertThatThrownBy(() -> execute(FILTERED_BM25 + plan)).hasMessageContaining("FEATURE_NEEDS_INDEX_REBUILD");
            assertThatThrownBy(() -> execute(EMPTY_FILTERED_BM25 + plan)).hasMessageContaining("FEATURE_NEEDS_INDEX_REBUILD");
        }
    }

    private void assertScalarRows()
    {
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE n = 1 AND m = 1"), row(1), row(3));
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE n = 1"), row(0), row(1), row(3));
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE m = 1"), row(1), row(2), row(3));
    }

    // Returns when the operation was seen held at the barrier
    private static long awaitHeld(Injections.Barrier barrier, Future<?> operation)
    {
        await().atMost(1, TimeUnit.MINUTES).until(() -> barrier.getCount() == 1 || operation.isDone());
        assertThat(operation).isNotDone();
        return System.nanoTime();
    }

    // The barrier lets the operation go after 20 seconds, which a test under load must not mistake for a held one
    private static void assertStillHeld(long heldSince, Future<?> operation)
    {
        assertThat(operation).isNotDone();
        assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - heldSince)).isLessThan(15);
    }

    private static void setVersion(Version version)
    {
        SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(version, Map.of()));
    }
}
