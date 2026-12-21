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

package org.apache.cassandra.distributed.upgrade;

import java.math.BigDecimal;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.disk.v1.KDTreeIndexSearcher;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An SAI index on a DESC decimal clustering column written by DataStax 4.0, whose terms are 16 bytes wide, is refused
 * by the queries of a 5.0 node until it is rebuilt.
 */
public class DataStax40DescDecimalIndexUpgradeTest extends DataStax40UpgradeTestBase
{
    @Test
    public void testDescDecimalIndex() throws Throwable
    {
        Version v40 = dataStax40Version();
        try (UpgradeableCluster cluster = init(clusterBuilder(1, v40).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int, c decimal, PRIMARY KEY (pk, c)) WITH CLUSTERING ORDER BY (c DESC)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX c_idx ON %s.t(c) USING 'StorageAttachedIndex'"));
            for (int i = 0; i < 5; i++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (pk, c) VALUES (0, " + i + ')'), ALL);
            cluster.get(1).flush(KEYSPACE);

            restart(cluster, 1, CURRENT_VERSION, "HCD_1");
            String rebuildException = FeatureNeedsIndexRebuildException.class.getName();
            String message = String.format(KDTreeIndexSearcher.INDEX_TERMS_HAVE_OTHER_WIDTH, "c_idx", 16, 24);
            cluster.setUncaughtExceptionsFilter(t -> t.getClass().getName().equals(rebuildException) && message.equals(t.getMessage()));
            for (String query : new String[]{ "SELECT c FROM %s.t WHERE c = 2", "SELECT c FROM %s.t WHERE c >= 1 AND c <= 3" })
            {
                assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace(query), ALL))
                .hasMessageContaining(RequestFailureReason.FEATURE_NEEDS_INDEX_REBUILD.name());
            }

            cluster.get(1).nodetoolResult("rebuild_index", KEYSPACE, "t", "c_idx").asserts().success();
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT c FROM %s.t WHERE c = 2"), ALL),
                       row(BigDecimal.valueOf(2)));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT c FROM %s.t WHERE c >= 1 AND c <= 3"), ALL),
                       row(BigDecimal.valueOf(3)), row(BigDecimal.valueOf(2)), row(BigDecimal.valueOf(1)));
        }
    }
}
