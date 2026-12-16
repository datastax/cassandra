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

package org.apache.cassandra.distributed.test.repair;

import java.util.Collections;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.repair.purge.RepairPurgeHistory;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

/**
 * A restart opens the tables without a schema change, so it must keep their repair purge history.
 */
public class RepairPurgeHistoryRestartTest extends TestBaseImpl
{
    @Test
    public void restartKeepsHistory() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(config -> config.set("repair_covered_tombstone_purge_enabled", true))
                                           .start()))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (k int PRIMARY KEY, v int) WITH compaction = " +
                                 "{'class': 'SizeTieredCompactionStrategy', 'only_purge_repair_covered_tombstones': 'true'}");

            String recorded = cluster.get(1).callOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
                Range<Token> range = new Range<>(new LongToken(10), new LongToken(20));
                cfs.recordRepairPurgeCoverage(Collections.singleton(range), 100, Collections.singleton(SystemKeyspace.getLocalHostId()));
                return cfs.getRepairPurgeHistory().toString();
            });
            assertNotEquals(cluster.get(1).callOnInstance(() -> RepairPurgeHistory.EMPTY.toString()), recorded);

            cluster.get(1).shutdown().get();
            cluster.get(1).startup();

            String reloaded = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").getRepairPurgeHistory().toString());
            assertEquals(recorded, reloaded);
        }
    }
}
