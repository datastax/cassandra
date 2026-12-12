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

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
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
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.memory.TrieMemtableIndex;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that an ORDER BY query executed as filter-then-sort switches to sort-then-filter above
 * {@link CassandraRelevantProperties#SAI_MAX_FILTER_THEN_SORT_KEYS}, and that each way of sorting stops at the
 * query timeout.
 */
public class FilterThenSortBoundsTest extends SAITester
{
    private static final int ROWS = 3000;
    private static final int LIMIT = 10;
    private static final String FILTER_THEN_SORT = " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";
    private static final String SORT_THEN_FILTER = " WITH optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}";

    private static volatile boolean deadlinePassed;

    @After
    public void restoreDefaults()
    {
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.reset();
        SAIUtil.resetCurrentVersion();
    }

    public static void passDeadline()
    {
        deadlinePassed = true;
    }

    public static boolean isDeadlinePassed()
    {
        return deadlinePassed;
    }

    /**
     * Half of the rows match {@code val = 0}; the first half of the table is flushed, the rest is in the memtable.
     */
    private String insertRows(boolean flushAll)
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, str_val text)");
        String valIndex = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        for (int i = 0; i < ROWS; i++)
        {
            execute("INSERT INTO %s (pk, val, str_val) VALUES (?, ?, ?)", i, i % 2, String.format("%06d", ROWS - i));
            if (i == ROWS / 2)
                flush();
        }
        if (flushAll)
            flush();
        return valIndex;
    }

    private Object[][] expectedRows(boolean ascending)
    {
        // str_val decreases with pk, and only even pks match
        List<Object[]> rows = new ArrayList<>();
        int lastEven = (ROWS - 1) & ~1;
        for (int i = 0; i < LIMIT; i++)
            rows.add(row(ascending ? lastEven - 2 * i : 2 * i));
        return rows.toArray(new Object[0][]);
    }

    /**
     * Ten partitions of 50 rows; {@code val = 0} matches the even clustering keys, and {@code str_val} increases
     * with the partition and clustering keys.
     */
    private void insertPartitionRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, str_val text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(str_val) USING 'StorageAttachedIndex'");
        for (int pk = 0; pk < 10; pk++)
            for (int ck = 0; ck < 50; ck++)
                execute("INSERT INTO %s (pk, ck, val, str_val) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, String.format("%06d", pk * 50 + ck));
        flush();
    }

    /**
     * Four partitions of 50 rows; {@code val = 0} matches the even clustering keys, and the vectors are closer to
     * {@code [0, 1]} the lower the partition and clustering keys.
     */
    private void insertVectorRows()
    {
        createTable("CREATE TABLE %s (pk int, ck int, val int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int pk = 0; pk < 4; pk++)
            for (int ck = 0; ck < 50; ck++)
                execute("INSERT INTO %s (pk, ck, val, vec) VALUES (?, ?, ?, ?)", pk, ck, ck % 2, vector((float) (pk * 50 + ck), 1f));
        flush();
    }

    /**
     * 200 rows of an index written in the given version; {@code val = 0} matches the even pks, and the documents
     * get longer, so score lower for {@code apple}, the higher the pk. The first half is flushed.
     */
    private void insertDocumentRows(Version version, boolean flushAll)
    {
        SAIUtil.setCurrentVersion(version);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, doc text)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(doc) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        for (int i = 0; i < 200; i++)
        {
            execute("INSERT INTO %s (pk, val, doc) VALUES (?, ?, ?)", i, i % 2, "apple" + " x".repeat(i));
            if (i == 100)
                flush();
        }
        if (flushAll)
            flush();
    }

    private static Injections.Counter switchCounter() throws Throwable
    {
        Injections.Counter switches = Injections.newCounter("switches")
                                                .add(newInvokePoint().onClass(QueryController.class).onMethod("switchToSortThenFilter"))
                                                .build();
        Injections.inject(switches);
        return switches;
    }

    /**
     * Makes every timeout check fail once the given invoke point has been reached, as if the query timed out there.
     *
     * @return the number of times the invoke point is reached
     */
    private static Injections.Counter timeOutAt(Supplier<InvokePointBuilder> read) throws Throwable
    {
        deadlinePassed = false;
        String test = FilterThenSortBoundsTest.class.getName();
        Injection deadline = Injections.newCustom("deadline")
                                       .add(read.get())
                                       .add(newActionBuilder().actions().doAction(test + ".passDeadline()"))
                                       .build();
        Injection timeout = Injections.newCustom("timeout")
                                      .add(newInvokePoint().onClass(QueryContext.class).onMethod("checkpoint"))
                                      .add(newActionBuilder().conditions().when(test + ".isDeadlinePassed()")
                                                             .actions().doThrow(Expression.newInstance(AbortedOperationException.class).args()))
                                      .build();
        Injections.Counter reads = Injections.newCounter("reads").add(read.get()).build();
        Injections.inject(deadline, timeout, reads);
        return reads;
    }

    private void assertTimesOut(String query)
    {
        assertThatThrownBy(() -> execute(query)).isInstanceOf(ReadTimeoutException.class);
    }

    @Test
    public void testSwitchToSortThenFilterAboveTheCap() throws Throwable
    {
        insertRows(false);
        Injections.Counter switches = switchCounter();
        TableQueryMetrics.PerTable.QueryPlanMetrics planMetrics = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                                                                           .queryMetrics()
                                                                                           .perTableMetrics.get(TableQueryMetrics.QueryKind.ALL)
                                                                                           .queryPlanMetrics;

        String asc = "SELECT pk FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT " + LIMIT;
        String desc = "SELECT pk FROM %s WHERE val = 0 ORDER BY str_val DESC LIMIT " + LIMIT;

        // below and at the cap: the keys are collected and sorted
        for (int maxKeys : new int[]{ ROWS, ROWS / 2 })
        {
            CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(maxKeys);
            assertRows(execute(asc + FILTER_THEN_SORT), expectedRows(true));
            assertRows(execute(desc + FILTER_THEN_SORT), expectedRows(false));
            assertThat(switches.get()).isEqualTo(0);
        }

        // above the cap: the same rows, through the ordered scan
        for (int maxKeys : new int[]{ ROWS / 2 - 1, 100, 1 })
        {
            switches.reset();
            CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(maxKeys);
            assertRows(execute(asc + FILTER_THEN_SORT), expectedRows(true));
            assertRows(execute(desc + FILTER_THEN_SORT), expectedRows(false));
            assertThat(switches.get()).isEqualTo(2);
        }

        // the query plan metrics count a switched query as sort-then-filter
        long sortThenFilter = planMetrics.sortThenFilterQueriesCompleted.getCount();
        long filterThenSort = planMetrics.filterThenSortQueriesCompleted.getCount();
        execute(asc + FILTER_THEN_SORT);
        assertThat(planMetrics.sortThenFilterQueriesCompleted.getCount()).isEqualTo(sortThenFilter + 1);
        assertThat(planMetrics.filterThenSortQueriesCompleted.getCount()).isEqualTo(filterThenSort);

        // sort-then-filter
        switches.reset();
        assertRows(execute(asc + SORT_THEN_FILTER), expectedRows(true));
        assertThat(switches.get()).isEqualTo(0);

        // no cap
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(0);
        assertRows(execute(asc + FILTER_THEN_SORT), expectedRows(true));
        assertThat(switches.get()).isEqualTo(0);
    }

    @Test
    public void testSwitchKeepsRestrictionOnOrderingColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, num int)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(num) USING 'StorageAttachedIndex'");
        for (int i = 0; i < ROWS; i++)
            execute("INSERT INTO %s (pk, val, num) VALUES (?, ?, ?)", i, i % 2, i);
        flush();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(100);
        Injections.Counter switches = switchCounter();
        Injections.Counter reads = Injections.newCounter("reads")
                                             .add(newInvokePoint().onClass(QueryController.class)
                                                                  .onMethod("getPartition"))
                                             .build();
        Injections.inject(reads);

        // 500 matching keys; the ordered scan starts at num = 2000
        assertRows(execute("SELECT pk FROM %s WHERE val = 0 AND num >= 2000 ORDER BY num ASC LIMIT 3" + FILTER_THEN_SORT),
                   row(2000), row(2002), row(2004));
        assertThat(switches.get()).isEqualTo(1);
        assertThat(reads.get()).isLessThan(100);
    }

    @Test
    public void testRestrictedQueryAboveTheCap() throws Throwable
    {
        insertPartitionRows();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(10);
        Injections.Counter switches = switchCounter();

        // 25 matching keys in the partition are collected and sorted
        assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 9 AND val = 0 ORDER BY str_val LIMIT 3" + FILTER_THEN_SORT),
                   row(9, 0), row(9, 2), row(9, 4));
        assertThat(switches.get()).isEqualTo(0);

        // 250 matching keys in the whole ring
        assertRows(execute("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY str_val LIMIT 3" + FILTER_THEN_SORT),
                   row(0, 0), row(0, 2), row(0, 4));
        assertThat(switches.get()).isEqualTo(1);
    }

    @Test
    public void testBm25SwitchAboveTheCap() throws Throwable
    {
        insertDocumentRows(Version.ED, false);
        Injections.Counter switches = switchCounter();
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT 3" + FILTER_THEN_SORT;

        // 100 matching keys
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(100);
        assertRows(execute(query), row(0), row(2), row(4));
        assertThat(switches.get()).isEqualTo(0);

        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(99);
        assertRows(execute(query), row(0), row(2), row(4));
        assertThat(switches.get()).isEqualTo(1);
    }

    @Test
    public void testAnnSwitchAboveTheCap() throws Throwable
    {
        insertVectorRows();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(20);
        Injections.Counter switches = switchCounter();

        // 100 matching keys
        assertRows(execute("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT),
                   row(0, 0), row(0, 2), row(0, 4));
        assertThat(switches.get()).isEqualTo(1);

        // 25 matching keys in the partition
        assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 2 AND val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT),
                   row(2, 0), row(2, 2), row(2, 4));
        assertThat(switches.get()).isEqualTo(2);

        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(25);
        assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 2 AND val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT),
                   row(2, 0), row(2, 2), row(2, 4));
        assertThat(switches.get()).isEqualTo(2);
    }

    @Test
    public void testAnnSwitchKeepsExplicitRerankK() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val int, vec vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int pk = 0; pk < 200; pk++)
            execute("INSERT INTO %s (pk, val, vec) VALUES (?, ?, ?)", pk, pk % 4, vector((float) pk, 1f));
        Injections.Counter switches = switchCounter();
        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT +
                       " AND ann_options = {'rerank_k': 3}";

        // 50 matching keys
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(200);
        assertRows(execute(query), row(0), row(4), row(8));
        assertThat(switches.get()).isEqualTo(0);

        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(20);
        assertRows(execute(query), row(0), row(4), row(8));
        assertThat(switches.get()).isEqualTo(1);
    }

    @Test
    public void testFailedSwitchReleasesIndexesOnce() throws Throwable
    {
        String valIndex = insertRows(false);
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(100);
        Injection failingSwitch = Injections.newCustom("failing_switch")
                                            .add(newInvokePoint().onClass(QueryController.class).onMethod("switchToSortThenFilter"))
                                            .add(newActionBuilder().actions().doThrow(Expression.newInstance(AbortedOperationException.class).args()))
                                            .build();
        Injections.inject(failingSwitch);

        String query = "SELECT pk FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT " + LIMIT + FILTER_THEN_SORT;
        assertTimesOut(query);
        for (SSTableIndex index : getIndexContext(valIndex).getView())
            assertThat(index.isReleased()).isFalse();

        Injections.deleteAll();
        assertRows(execute(query), expectedRows(true));
    }

    @Test
    public void testSSTableSortLookupsStopAtTimeout() throws Throwable
    {
        insertRows(true);
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(ROWS);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(IndexSearcher.class).onMethod("encode"));

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT " + LIMIT + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testMemtableSortLookupsStopAtTimeout() throws Throwable
    {
        insertRows(false);
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(ROWS);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(TrieMemtableIndex.class).onMethod("getCellForKey"));

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY str_val ASC LIMIT " + LIMIT + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testSkippedKeysStopAtTimeout() throws Throwable
    {
        insertPartitionRows();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(10);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(StorageAttachedIndexSearcher.ScoreOrderedResultRetriever.class)
                                                                    .onMethod("isInRange"));

        // the ordered scan returns the keys of the other partitions first; a single partition read reports the
        // aborted local read as a failure
        assertThatThrownBy(() -> execute("SELECT pk, ck FROM %s WHERE pk = 9 AND val = 0 ORDER BY str_val LIMIT 3" + SORT_THEN_FILTER))
        .isInstanceOf(ReadFailureException.class);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testBm25DocumentReadsStopAtTimeout() throws Throwable
    {
        // indexes written before ED read the documents of the matching keys
        insertDocumentRows(Version.EC, true);
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(200);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(InvertedIndexSearcher.class).onMethod("readColumn"));

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testBm25OrderedScanStopsAtTimeout() throws Throwable
    {
        insertDocumentRows(Version.ED, true);
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(10);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(DocLengthsReader.class).onMethod("get"));

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testAnnKeyMappingStopsAtTimeout() throws Throwable
    {
        insertVectorRows();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(200);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(V2VectorIndexSearcher.class)
                                                                    .onMethod("flatmapPrimaryKeysToBitsAndRows")
                                                                    .at("INVOKE PrimaryKeyMap.exactRowIdOrInvertedCeiling"));

        assertTimesOut("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testBm25ScoringStopsAtTimeout() throws Throwable
    {
        insertDocumentRows(Version.ED, true);
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(10);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass(BM25Utils.class).onMethod("scoreDoc"));

        assertTimesOut("SELECT pk FROM %s WHERE val = 0 ORDER BY doc BM25 OF 'apple' LIMIT " + LIMIT + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }

    @Test
    public void testSSTableAnnBruteForceStopsAtTimeout() throws Throwable
    {
        insertVectorRows();
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(200);
        Injections.Counter reads = timeOutAt(() -> newInvokePoint().onClass("org.apache.cassandra.index.sai.utils.SegmentRowIdOrdinalPairs$1")
                                                                    .onMethod("topScore"));

        assertTimesOut("SELECT pk, ck FROM %s WHERE val = 0 ORDER BY vec ANN OF [0, 1] LIMIT 3" + FILTER_THEN_SORT);
        assertThat(reads.get()).isEqualTo(1);
    }
}
