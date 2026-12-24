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
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.schema.ColumnMetadata;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_BM25_COMPUTE_EC_TERM_COUNT;
import static org.apache.cassandra.utils.MonotonicClock.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class BM25DocumentLengthTest extends SAITester
{
    private static final String HYBRID_SELECT = "SELECT c FROM %s WHERE n = 1 ORDER BY v BM25 OF 'apple' LIMIT 1";

    private String literalIndex;
    private String numericIndex;

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testAverageDocumentLength()
    {
        try (WithProperties properties = new WithProperties(SAI_BM25_COMPUTE_EC_TERM_COUNT.getKey(), "false"))
        {
            createIndexAtVersion(Version.ED);
            float expected = score(sortFirst());
            createIndexAtVersion(Version.EC);
            // Only the longest document matches, so averaging over matches gives it a higher score.
            float local = score(sortFirst());
            assertThat(local).isGreaterThan(expected);

            properties.set(SAI_BM25_COMPUTE_EC_TERM_COUNT, true);
            assertThat(score(sortFirst())).isEqualTo(expected);
            assertThat(score(filterFirst())).isEqualTo(expected);

            properties.set(SAI_BM25_COMPUTE_EC_TERM_COUNT, false);
            assertThat(score(sortFirst())).isEqualTo(local);
        }
    }

    @Test
    public void testMultipleSegmentsAndMemtable()
    {
        try (WithProperties ignored = new WithProperties(SAI_BM25_COMPUTE_EC_TERM_COUNT.getKey(), "true"))
        {
            createIndexAtVersion(Version.EC);
            execute("INSERT INTO %s (k, c, v) VALUES (0, 4, 'pear')");
            flush();
            long original = SegmentBuilder.updateLastValidSegmentRowId(1);
            try
            {
                compact();
            }
            finally
            {
                SegmentBuilder.updateLastValidSegmentRowId(original);
            }

            SAIUtil.setCurrentVersion(Version.GA);
            execute("INSERT INTO %s (k, c, v) VALUES (0, 5, 'banana pear peach orange')");
            String select = "SELECT c FROM %s ORDER BY v BM25 OF 'banana' LIMIT 1";
            float memtable = score(select);
            flush();
            float mixed = score(select);
            compact();
            float allGa = score(select);
            assertThat(memtable).isEqualTo(allGa);
            assertThat(mixed).isEqualTo(allGa);
        }
    }

    @Test
    public void testTimeoutWaitingForDocumentLengths() throws Throwable
    {
        String select = "SELECT c FROM %s WHERE n = 1 ORDER BY v BM25 OF 'apple' LIMIT 1";
        try (WithProperties ignored = new WithProperties(SAI_BM25_COMPUTE_EC_TERM_COUNT.getKey(), "true"))
        {
            createIndexAtVersion(Version.ED);
            float expected = score(select);
            createIndexAtVersion(Version.EC);

            Injections.Barrier blockRead = Injections.newBarrier("block_doc_lengths_read", 2, false)
                                                     .add(InvokePointBuilder.newInvokePoint()
                                                                            .onClass(DocLengthsReader.class)
                                                                            .onMethod("totalTermCount"))
                                                     .build();
            Injections.inject(blockRead);
            ExecutorService executor = Executors.newFixedThreadPool(2);
            try
            {
                Future<Float> first = executor.submit(() -> score(select));
                waitForAssert(() -> assertThat(blockRead.getCount()).isEqualTo(1));

                // A second query waiting for the first query's read fails at its own timeout
                Future<Float> timedOut = executor.submit(() -> {
                    ReadCommand second = parseReadCommand(select);
                    long timeout = TimeUnit.SECONDS.toNanos(1);
                    second.setMonitoringTime(approxTime.now(), false, timeout, timeout);
                    return score(second);
                });
                assertThatThrownBy(() -> timedOut.get(10, TimeUnit.SECONDS)).hasRootCauseInstanceOf(AbortedOperationException.class);
                assertThat(first).isNotDone();
                assertThat(blockRead.getCount()).isEqualTo(1);

                blockRead.countDown();
                assertThat(first.get(30, TimeUnit.SECONDS)).isEqualTo(expected);
                assertThat(score(select)).isEqualTo(expected);
            }
            finally
            {
                blockRead.countDown();
                executor.shutdownNow();
            }
        }
    }

    // The BM25 index alone orders the rows and the results are filtered (sort-then-filter)
    private String sortFirst()
    {
        return HYBRID_SELECT + " WITH included_indexes = {" + literalIndex + '}';
    }

    // The numeric index alone selects the rows, which are then ordered by BM25 (filter-then-sort)
    private String filterFirst()
    {
        return HYBRID_SELECT + " WITH included_indexes = {" + numericIndex + '}';
    }

    private void createIndexAtVersion(Version version)
    {
        SAIUtil.setCurrentVersion(version);
        createTable("CREATE TABLE %s (k int, c int, n int, v text, PRIMARY KEY (k, c))");
        literalIndex = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        numericIndex = createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, c, n, v) VALUES (0, 1, 1, 'orange')");
        execute("INSERT INTO %s (k, c, n) VALUES (0, 2, 1)");
        execute("INSERT INTO %s (k, c, n, v) VALUES (0, 3, 1, 'apple apple pear peach')");
        flush();
    }

    private float score(String query)
    {
        return score(parseReadCommand(query));
    }

    private float score(ReadCommand command)
    {
        var scoreColumn = ColumnMetadata.syntheticScoreColumn(getColumn("v"), FloatType.instance);
        try (var controller = command.executionController();
             var partitions = command.executeInternal(controller);
             var rows = partitions.next())
        {
            return FloatType.instance.compose(rows.next().getCell(scoreColumn).buffer());
        }
    }
}
