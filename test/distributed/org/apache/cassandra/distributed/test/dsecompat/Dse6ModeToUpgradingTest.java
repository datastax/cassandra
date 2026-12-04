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
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.service.DsePeersRecord;
import org.apache.cassandra.service.DseUpgradeMarker;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * {@code DSE_6_9} -> {@code UPGRADING} -> {@code NONE}, one node at a time (see {@link DseModeToUpgradingTestBase}),
 * and the startup check of the DSE 6 mode refusing the files of a node that ran outside it.
 */
public class Dse6ModeToUpgradingTest extends DseModeToUpgradingTestBase
{
    @Test
    public void dse69ToUpgradingThenNone() throws Throwable
    {
        try (WithProperties properties = new WithProperties()
                                         .set(STORAGE_COMPATIBILITY_MODE_DSE_RESTRICTIONS_LOCAL_CHECK_ONLY, true)
                                         .clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = Cluster.build(NODES)
                                      .withDynamicPortAllocation(true)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("storage_compatibility_mode", "HCD_1")
                                                        .set("uuid_sstable_identifiers_enabled", false)
                                                        .set("paxos_variant", "v1"))
                                      .createWithoutStarting())
        {
            // nodes that stand for upgraded DSE 6.9 nodes: a first start without the mode on the trie version DSE
            // reads, then a restart in the mode, which refuses a node that has not joined its ring
            String bbVersion = InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION;
            try (WithProperties bb = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, bbVersion))
            {
                cluster.startup();
                init(cluster, NODES);
                createTables(cluster);
                for (IInvokableInstance instance : cluster)
                    restart(instance, "DSE_6_9");
            }

            rollToUpgradingThenNone(cluster, () -> List.of(DseUpgradeMarker.path().toString(),
                                                           DsePeersRecord.path().toString(),
                                                           DsePeersRecord.path() + ".tmp"),
                                    "DSE_6_9", "DSE_6", "cc-[0-9]+-bti-Data\\.db");
        }
    }
}
