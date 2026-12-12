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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.util.Iterator;

import com.google.common.collect.Iterators;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Paged reads of the in-JVM coordinator ({@code ICoordinator#executeWithPaging}) whose replicas attach warnings to
 * their responses: the coordinator warnings have to be tracked on every page, the first one being read on the
 * instance and the next ones by the thread iterating over the result.
 */
public class PagingWithReplicaWarningsTest extends TestBaseImpl
{
    private static final int ROWS = 3;

    @Test
    public void testWarningsOnEveryPage() throws IOException
    {
        // a query reading more than one SSTable index makes the replica warn
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("sai_sstable_indexes_per_query_warn_threshold", 1))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.tbl (v) USING 'sai'"));
            cluster.disableAutoCompaction(KEYSPACE);
            SAIUtil.waitForIndexQueryableOnFirstNode(cluster, KEYSPACE);

            // one SSTable, and so one SSTable index, per row, as compaction is disabled
            for (int i = 0; i < ROWS; i++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, 0)"), ConsistencyLevel.ALL, i);
                cluster.get(1).flush(KEYSPACE);
            }

            String warningsMetric = "org.apache.cassandra.metrics.keyspace.TooManySSTableIndexesReadWarnings." + KEYSPACE;
            Iterator<Object[]> rows = cluster.coordinator(1).executeWithPaging(withKeyspace("SELECT pk FROM %s.tbl WHERE v = 0"),
                                                                               ConsistencyLevel.ALL,
                                                                               1);
            // only the first page has been read so far, on the instance
            long firstPageWarnings = cluster.get(1).metrics().getCounter(warningsMetric);

            // iterating over the result reads the next pages, on this thread
            assertThat(Iterators.size(rows)).isEqualTo(ROWS);

            // the warnings of the pages read by this thread are counted: one row per page, so ROWS - 1 more pages
            assertThat(cluster.get(1).metrics().getCounter(warningsMetric) - firstPageWarnings).isGreaterThanOrEqualTo(ROWS - 1);
        }
    }
}
