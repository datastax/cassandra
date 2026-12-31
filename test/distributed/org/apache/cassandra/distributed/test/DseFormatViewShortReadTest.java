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

package org.apache.cassandra.distributed.test;

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Short reads of a view in DSE's format: each replica has live rows that are dead on the other for want of their
 * required cell.
 */
public class DseFormatViewShortReadTest extends TestBaseImpl
{
    private static final int PARTITIONS = 3;
    private static final int ROWS = 12;

    @Test
    public void testShortReads() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("materialized_views_enabled", true)
                                                                       .set("hinted_handoff_enabled", false)
                                                                       .set("read_request_timeout", "30s")
                                                                       .set("range_request_timeout", "30s"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, PRIMARY KEY (k, c))"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s.mv AS SELECT k, c, v FROM %<s.t " +
                                              "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL " +
                                              "PRIMARY KEY (k, c, v) WITH read_repair = 'NONE'"));
            cluster.get(1).runOnInstance(() -> DseFormatViews.toDseFormat(KEYSPACE, "mv"));
            for (IInvokableInstance node : cluster)
                Util.spinAssertEquals(true,
                                      () -> node.callOnInstance(() -> Keyspace.open(KEYSPACE)
                                                                              .viewManager
                                                                              .getByName("mv")
                                                                              .getDefinition()
                                                                              .isDseFormat()),
                                      60);
            String insert = withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, ?, 1)");
            for (int k = 0; k < PARTITIONS; k++)
            {
                for (int c = 0; c < ROWS; c++)
                    cluster.coordinator(1).execute(insert, ALL, k, c);
            }

            // of three rows, one is dead on the first replica only, the next on the second only
            cluster.filters().verbs(Verb.MUTATION_REQ.id, Verb.HINT_REQ.id).drop();
            String count = withKeyspace("SELECT COUNT(*) FROM %s.mv");
            for (int node = 1; node <= 2; node++)
            {
                IInvokableInstance replica = cluster.get(node);
                for (int k = 0; k < PARTITIONS; k++)
                {
                    for (int c = node - 1; c < ROWS; c += 3)
                        replica.executeInternal(withKeyspace("DELETE v FROM %s.t WHERE k = ? AND c = ?"), k, c);
                }
                Util.spinAssertEquals(PARTITIONS * ROWS * 2L / 3, () -> replica.executeInternal(count)[0][0], 60);
            }

            for (int node = 1; node <= 2; node++)
            {
                ICoordinator coordinator = cluster.coordinator(node);
                String partition = withKeyspace("SELECT c FROM %s.mv WHERE k = 1");
                assertRows(coordinator.execute(partition, ALL), row(2), row(5), row(8), row(11));
                assertRows(coordinator.execute(partition + " LIMIT 1", ALL), row(2));
                assertRows(coordinator.execute(partition + " LIMIT 3", ALL), row(2), row(5), row(8));
                assertRows(coordinator.execute(partition + " ORDER BY c DESC LIMIT 2", ALL), row(11), row(8));
                assertRows(coordinator.execute(count + " WHERE k = 1", ALL), row(4L));
                assertRows(coordinator.execute(count, ALL), row(12L));

                List<Object[]> all = new ArrayList<>();
                for (Object[] key : coordinator.execute(withKeyspace("SELECT DISTINCT k FROM %s.t"), ALL))
                {
                    for (int c = 2; c < ROWS; c += 3)
                        all.add(row(key[0], c));
                }
                String range = withKeyspace("SELECT k, c FROM %s.mv");
                assertRows(coordinator.execute(range + " LIMIT 6", ALL), all.subList(0, 6).toArray(new Object[0][]));
                for (int pageSize : new int[]{ 1, 2, 5 })
                {
                    assertRows(coordinator.executeWithPaging(partition, ALL, pageSize),
                               row(2), row(5), row(8), row(11));
                    assertRows(coordinator.executeWithPaging(partition + " LIMIT 3", ALL, pageSize),
                               row(2), row(5), row(8));
                    assertRows(coordinator.executeWithPaging(range, ALL, pageSize), all.iterator());
                    assertRows(coordinator.executeWithPaging(count, ALL, pageSize), row(12L));
                }
            }
        }
    }
}
