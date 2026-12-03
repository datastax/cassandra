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

package org.apache.cassandra.distributed.test.dsecompat;

import java.util.List;

import org.junit.Test;

import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.db.Dse51SystemTables;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.service.DsePeersRecord;
import org.apache.cassandra.service.DseUpgradeMarker;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * {@code DSE_5_1} -> {@code UPGRADING} -> {@code NONE}, one node at a time (see {@link DseModeToUpgradingTestBase}),
 * with the nodes of {@link Dse51NewNodes}, and the startup check of the DSE 5.1 mode refusing the files of a node that
 * ran outside it.
 */
public class Dse51ModeToUpgradingTest extends DseModeToUpgradingTestBase
{
    @Test
    public void dse51ToUpgradingThenNone() throws Throwable
    {
        try (WithProperties properties = new WithProperties()
                                         .set(STORAGE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY, true)
                                         .clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = Cluster.build(NODES)
                                      .withDynamicPortAllocation(true)
                                      .withInstanceInitializer(Dse51NewNodes::install)
                                      .withConfig(c -> {
                                          Dse51NewNodes.configure(c.with(NETWORK, GOSSIP));
                                          c.set("paxos_variant", "v1");
                                      })
                                      .start())
        {
            try (WithProperties ddl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true))
            {
                init(cluster, NODES);
                createTables(cluster);
            }

            rollToUpgradingThenNone(cluster, () -> {
                InternodeCompatibilityMode mode = InternodeCompatibilityMode.DSE_5_1;
                return List.of(DseUpgradeMarker.path(mode).toString(),
                               DsePeersRecord.path(mode).toString(),
                               DsePeersRecord.path(mode) + ".tmp",
                               Dse51SystemTables.recordPath().toString(),
                               Dse51SystemTables.recordPath() + ".tmp");
            }, "DSE_5_1", "DSE_5_1", "oa-[0-9]+-big-Data\\.db");
        }
    }
}
