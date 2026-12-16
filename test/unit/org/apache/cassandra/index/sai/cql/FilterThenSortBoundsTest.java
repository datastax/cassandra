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

import java.util.Collection;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.InvertedIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v1.postings.PostingsReader;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.CassandraDiskAnn;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests two things about SAI ORDER BY queries:
 * <ul>
 *   <li>a query executed as filter-then-sort switches to sort-then-filter when more keys match than
 *   {@link CassandraRelevantProperties#SAI_MAX_FILTER_THEN_SORT_KEYS};</li>
 *   <li>every sorting path stops when the query times out.</li>
 * </ul>
 */
public class FilterThenSortBoundsTest extends SAITester
{
    private static final String FILTER_THEN_SORT = " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";
    private static final String SORT_THEN_FILTER = " WITH optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}";

    private static volatile Injections.Counter reads;
    private static volatile int readsToDeadline;

    @After
    public void restoreDefaults()
    {
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.reset();
        CassandraRelevantProperties.SAI_QUERY_PLAN_METRICS_ENABLED.reset();
        SAIUtil.resetCurrentVersion();
    }

    public static boolean isDeadlinePassed()
    {
        return reads.get() >= readsToDeadline;
    }

    /**
     * Two partitions of 6 rows; {@code val = 0} matches the even clustering keys, and {@code str_val} decreases with
     * the partition and clustering keys.
     *
     * @return the name of the index on {@code val}
     */
    private String insertRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, str_val text, PRIMARY KEY (pk, ck))");
        String valIndex = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 2; pk++)
            for (int ck = 0; ck < 6; ck++)
                execute("INSERT INTO %s (pk, ck, val, str_val) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, String.format("%02d", 20 - pk * 6 - ck));
        return valIndex;
    }

    private String insertDocumentRows()
    {
        SAIUtil.setCurrentVersion(Version.ED);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        String docIndex = createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int pk = 0; pk < 20; pk++)
        {
            execute("INSERT INTO %s (pk, val, doc) VALUES (?, ?, ?)", pk, pk % 2, "apple" + " x".repeat(pk));
            if (pk == 9)
                flush();
        }
        flush();
        return docIndex;
    }

    private void insertVectorRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int pk = 0; pk < 2; pk++)
            for (int ck = 0; ck < 10; ck++)
                execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, vector((float) (pk * 10 + ck), 1f));
        flush();
    }

    private void insertInterleavedDocumentRows(boolean flush)
    {
        createTable("CREATE TABLE %s (pk int, ck int, doc text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        // no row has both terms, and there are more rows than the 1024 steps between two timeout checks
        for (int ck = 0; ck < 2048; ck++)
            execute("INSERT INTO %s (pk, ck, doc) VALUES (1, ?, ?)", ck, ck % 2 == 0 ? "apple" : "pear");
        if (flush)
            flush();
    }

    private TableQueryMetrics.PerTable perTableMetrics()
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .queryMetrics()
                                        .perTableMetrics.get(TableQueryMetrics.QueryKind.ALL);
    }

    /**
     * Runs a filter-then-sort query, and checks its rows and whether it switched to sort-then-filter.
     */
    private void assertSwitch(boolean switched, String query, Object[]... rows)
    {
        TableQueryMetrics.PerTable.QueryPlanMetrics planMetrics = perTableMetrics().queryPlanMetrics;
        long sortThenFilter = planMetrics.sortThenFilterQueriesCompleted.getCount();
        long filterThenSort = planMetrics.filterThenSortQueriesCompleted.getCount();
        assertRows(execute(query), rows);
        assertThat(planMetrics.sortThenFilterQueriesCompleted.getCount() - sortThenFilter).isEqualTo(switched ? 1 : 0);
        assertThat(planMetrics.filterThenSortQueriesCompleted.getCount() - filterThenSort).isEqualTo(switched ? 0 : 1);
    }

    /**
     * Makes every timeout check fail once the given invoke point has been reached the given number of times, as if
     * the query timed out there.
     *
     * @return the number of times the invoke point is reached
     */
    private static Injections.Counter timeOutAt(InvokePointBuilder read, int readsToDeadline) throws Throwable
    {
        Injections.deleteAll();
        reads = Injections.newCounter("reads").add(read).build();
        FilterThenSortBoundsTest.readsToDeadline = readsToDeadline;
        Injections.inject(reads, Injections.newCustom("timeout")
                                           .add(newInvokePoint().onClass(QueryContext.class).onMethod("checkpoint"))
                                           .add(newActionBuilder().conditions().when(FilterThenSortBoundsTest.class.getName() + ".isDeadlinePassed()")
                                                                  .actions().doThrow(Expression.newInstance(AbortedOperationException.class).args()))
                                           .build());
        return reads;
    }

    private static Injections.Counter timeOutAt(InvokePointBuilder read) throws Throwable
    {
        return timeOutAt(read, 1);
    }

    private void assertTimesOut(String query)
    {
        assertThatThrownBy(() -> execute(query)).isInstanceOf(ReadTimeoutException.class);
    }

    @Test
    public void testSwitchToSortThenFilterAboveTheCap()
    {
        insertRows();
        String query = "SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val LIMIT 3" + FILTER_THEN_SORT;

        // 6 matching keys in the whole ring
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(6);
        assertSwitch(false, query, row(1, 4), row(1, 2), row(1, 0));
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(5);
        assertSwitch(true, query, row(1, 4), row(1, 2), row(1, 0));
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(0);
        assertSwitch(false, query, row(1, 4), row(1, 2), row(1, 0));

        // 3 matching keys in a partition: the cap doesn't apply to a restricted generic ORDER BY
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(2);
        assertSwitch(false, "SELECT pk, ck FROM %s WHERE pk = 0 AND val = 0 ORDER BY str_val LIMIT 2" + FILTER_THEN_SORT,
                     row(0, 4), row(0, 2));
    }

    /**
     * A key without a clustering stands for the rows of its partition, which count against the cap once they replace it.
     */
    @Test
    public void testSwitchWhenPartitionLevelKeysExpandAboveTheCap()
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(pk) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, s) VALUES (1, 1)");
        for (int ck = 0; ck < 6; ck++)
            execute("INSERT INTO %s (pk, ck, b) VALUES (1, ?, ?)", ck, 20 - ck);
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (2, 0, 2, 7)");

        // 7 rows to sort: the 6 rows of partition 1 and the row of partition 2
        for (String restriction : new String[]{ "s = 1", "pk = 1" })
        {
            String query = "SELECT pk, ck FROM %s WHERE " + restriction + " OR a = 2 ORDER BY b LIMIT 3" + FILTER_THEN_SORT;
            CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(7);
            assertSwitch(false, query, row(2, 0), row(1, 5), row(1, 4));
            CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(6);
            assertSwitch(true, query, row(2, 0), row(1, 5), row(1, 4));
        }
    }

    @Test
    public void testSwitchKeepsRestrictionOnOrderingColumn()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, num int)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(num) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, val, num) VALUES (?, ?, ?)", pk, pk % 2, pk);
        flush();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(2);
        long keysFetched = perTableMetrics().totalKeysFetched.getCount();

        // 10 matching keys; the ordered scan starts at num = 80
        assertSwitch(true, "SELECT pk FROM %s WHERE val = 0 AND num >= 80 ORDER BY num LIMIT 3" + FILTER_THEN_SORT,
                     row(80), row(82), row(84));
        assertThat(perTableMetrics().totalKeysFetched.getCount() - keysFetched).isLessThan(20);
    }

    @Test
    public void testBm25SwitchAboveTheCap()
    {
        insertDocumentRows();
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT 3" + FILTER_THEN_SORT;

        // 10 matching keys
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(10);
        assertSwitch(false, query, row(0), row(2), row(4));
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(9);
        assertSwitch(true, query, row(0), row(2), row(4));
    }

    @Test
    public void testAnnSwitchAboveTheCap()
    {
        insertVectorRows();

        // 10 matching keys in the whole ring, 5 in a partition
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(4);
        assertSwitch(true, "SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT,
                     row(0, 0), row(0, 2), row(0, 4));
        assertSwitch(true, "SELECT pk, ck FROM %s WHERE pk = 1 AND val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT,
                     row(1, 0), row(1, 2), row(1, 4));
        // the switched search doesn't ask for more than an explicit rerank_k
        assertSwitch(true, "SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT +
                           " AND ann_options = {'rerank_k': 3}",
                     row(0, 0), row(0, 2), row(0, 4));
    }

    @Test
    public void testFailedSwitchReleasesIndexesOnce() throws Throwable
    {
        String valIndex = insertRows();
        flush();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(1);
        Injections.inject(Injections.newCustom("failing_scan")
                                    .add(newInvokePoint().onClass(SSTableIndex.class).onMethod("orderBy"))
                                    .add(newActionBuilder().actions().doThrow(Expression.newInstance(AbortedOperationException.class).args()))
                                    .build());

        String query = "SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val LIMIT 3" + FILTER_THEN_SORT;
        assertTimesOut(query);
        for (SSTableIndex index : getIndexContext(valIndex).getView())
            assertThat(index.isReleased()).isFalse();

        Injections.deleteAll();
        assertRows(execute(query), row(1, 4), row(1, 2), row(1, 0));
    }

    @Test
    public void testSortLookupsStopAtTimeout() throws Throwable
    {
        insertRows();
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY str_val LIMIT 3" + FILTER_THEN_SORT;

        // 6 matching keys in the memtable, then in an SSTable
        Injections.Counter cellReads = timeOutAt(newInvokePoint().onClass(TrieMemtableIndex.class).onMethod("getCellForKey"));
        assertTimesOut(query);
        assertThat(cellReads.get()).isLessThan(6);

        flush();
        Injections.Counter rowReads = timeOutAt(newInvokePoint().onClass(IndexSearcher.class).onMethod("encode"));
        assertTimesOut(query);
        assertThat(rowReads.get()).isLessThan(6);
    }

    @Test
    public void testSkippedKeysStopAtTimeout() throws Throwable
    {
        insertRows();
        flush();
        Injections.Counter skips = timeOutAt(newInvokePoint().onClass(StorageAttachedIndexSearcher.ScoreOrderedResultRetriever.class)
                                                             .onMethod("isInRange"));

        // the ordered scan returns the 6 keys of partition 1 first; a single partition read reports the aborted local
        // read as a failure
        assertThatThrownBy(() -> execute("SELECT pk, ck FROM %s WHERE pk = 0 AND val = 0 ORDER BY str_val LIMIT 3" + SORT_THEN_FILTER))
        .isInstanceOf(ReadFailureException.class);
        assertThat(skips.get()).isLessThan(6);
    }

    @Test
    public void testBm25DocumentReadsStopAtTimeout() throws Throwable
    {
        insertDocumentRows();
        Injections.Counter documents = timeOutAt(newInvokePoint().onClass(InvertedIndexSearcher.class).onMethod("readColumn"));

        // 5 matching keys in each SSTable
        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT 3" + FILTER_THEN_SORT);
        assertThat(documents.get()).isLessThan(5);
    }

    @Test
    public void testBm25OrderedScanStopsAtTimeout() throws Throwable
    {
        insertDocumentRows();
        Injections.Counter lengths = timeOutAt(newInvokePoint().onClass(DocLengthsReader.class).onMethod("get"));

        // 10 documents in each SSTable
        assertTimesOut("SELECT pk FROM %s ORDER BY doc BM25 OF 'apple' LIMIT 3");
        assertThat(lengths.get()).isLessThan(10);
    }

    @Test
    public void testBm25ScoringStopsAtTimeout() throws Throwable
    {
        // one SSTable with more documents than a check interval
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int pk = 0; pk < 1100; pk++)
            execute("INSERT INTO %s (pk, doc) VALUES (?, 'apple')", pk);
        flush();
        Injections.Counter scores = timeOutAt(newInvokePoint().onClass(BM25Utils.class).onMethod("scoreDoc"), 2);

        assertTimesOut("SELECT pk FROM %s ORDER BY doc BM25 OF 'apple' LIMIT 3");
        assertThat(scores.get()).isLessThanOrEqualTo(2 + 1024);
    }

    @Test
    public void testAnnKeyMappingStopsAtTimeout() throws Throwable
    {
        insertVectorRows();
        Injections.Counter mappings = timeOutAt(newInvokePoint().onClass(V2VectorIndexSearcher.class)
                                                                .onMethod("flatmapPrimaryKeysToBitsAndRows")
                                                                .at("INVOKE PrimaryKeyMap.exactRowIdOrInvertedCeiling"));

        // 10 matching keys
        assertTimesOut("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT);
        assertThat(mappings.get()).isLessThan(10);
    }

    @Test
    public void testBm25PostingsIntersectionStopsAtTimeout() throws Throwable
    {
        insertInterleavedDocumentRows(true);
        Injections.Counter advances = timeOutAt(newInvokePoint().onClass(PostingsReader.class).onMethod("advance"));

        assertTimesOut("SELECT ck FROM %s ORDER BY doc BM25 OF 'apple pear' LIMIT 1");
        assertThat(advances.get()).isLessThanOrEqualTo(1024);
    }

    @Test
    public void testBm25MemtableIntersectionStopsAtTimeout() throws Throwable
    {
        insertInterleavedDocumentRows(false);
        Injections.Counter skips = timeOutAt(newInvokePoint().onClass("org.apache.cassandra.index.sai.memory.TrieMemoryIndex$SortedSetKeyRangeIterator")
                                                             .onMethod("performSkipTo"));

        assertTimesOut("SELECT ck FROM %s ORDER BY doc BM25 OF 'apple pear' LIMIT 1");
        assertThat(skips.get()).isLessThanOrEqualTo(1024);
    }

    @Test
    public void testAnnSegmentSearchesStopAtTimeout() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, vec vector<float, 2>)");
        for (int pk = 0; pk < 40; pk++)
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", pk, vector((float) pk, 1f));
        flush();
        // an index of 3 segments
        long lastValidSegmentRowId = SegmentBuilder.updateLastValidSegmentRowId(17);
        try
        {
            createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(lastValidSegmentRowId);
        }
        Injections.Counter searches = timeOutAt(newInvokePoint().onClass(CassandraDiskAnn.class).onMethod("search"));

        assertTimesOut("SELECT pk FROM %s ORDER BY vec ANN OF [1, 1] LIMIT 1");
        assertThat(searches.get()).isLessThan(3);
    }

    @Test
    public void testSlowQueryLogAfterSwitchReleasesIndexes()
    {
        String docIndex = insertDocumentRows();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(9);
        CassandraRelevantProperties.SAI_QUERY_PLAN_METRICS_ENABLED.setBoolean(false);

        // a slow query logs its plan once it has completed and released its indexes
        ReadCommand command = parseReadCommand("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT 3" + FILTER_THEN_SORT);
        command.setMonitoringTime(approxTime.now() - SECONDS.toNanos(1), false, SECONDS.toNanos(30), 1);
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator iterator = command.executeLocally(controller))
        {
            command.createResponse(iterator, controller.getRepairedDataInfo());
        }
        assertThat(command.isSlow()).isTrue();
        command.complete();

        Collection<SSTableIndex> indexes = getIndexContext(docIndex).getView().getIndexes();
        assertThat(indexes).isNotEmpty();
        dropIndex("DROP INDEX %s." + docIndex);
        for (SSTableIndex index : indexes)
            assertThat(index.isReleased()).isTrue();
    }

    @Test
    public void testIndexSearchStoppedAtTimeoutClosesPostings() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, str_val text)");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, str_val) VALUES (0, 'a')");
        flush();
        var postings = ((ColumnQueryMetrics.TrieIndexMetrics) getIndexContext(index).getColumnQueryMetrics()).currentOpenPostingLists;
        long openPostings = postings.getCount();
        // the search of the SSTable index times out as it reads its first key, after it has opened the postings
        timeOutAt(newInvokePoint().onClass(IndexSearcher.class).onMethod("toPrimaryKeyIterator"));

        assertTimesOut("SELECT pk FROM %s WHERE str_val = 'a'");
        assertThat(postings.getCount()).isEqualTo(openPostings);
    }
}
