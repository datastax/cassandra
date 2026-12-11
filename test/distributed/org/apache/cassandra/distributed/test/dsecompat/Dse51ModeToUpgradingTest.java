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
import java.util.Map;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IIsolatedExecutor.SerializableCallable;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.service.DseUpgradeMarker;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * {@code DSE_5_1} -> {@code UPGRADING} -> {@code NONE}, one node at a time (see {@link DseModeToUpgradingTestBase}):
 * the big me sstables of the mode are read after the switch, and the startup check of the DSE 5.1 mode refuses the
 * files of a node that ran outside it.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse51ModeToUpgradingTest extends DseModeToUpgradingTestBase
{
    /** The files of the upgrade from DSE 5.1 a node deletes while it is stopped, before its start in UPGRADING. */
    static final SerializableCallable<List<String>> UPGRADE_FILES = () -> List.of(DseUpgradeMarker.path().toString());

    @Test
    public void dse51ToUpgradingThenNone() throws Throwable
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = Cluster.build(NODES)
                                      .withDynamicPortAllocation(true)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("storage_compatibility_mode", "HCD_1")
                                                        .set("uuid_sstable_identifiers_enabled", false)
                                                        .set("sstable", Map.of("selected_format", "big"))
                                                        .set("paxos_variant", "v1"))
                                      .createWithoutStarting())
        {
            // nodes that stand for upgraded DSE 5.1 nodes: a first start without the mode, then a restart in the
            // mode, which refuses a node that has not joined its ring
            cluster.startup();
            init(cluster, NODES);
            createTables(cluster);
            for (IInvokableInstance instance : cluster)
                restart(instance, "DSE_5_1");

            // the system.local sstables written outside the mode are big oa, which the check of DSE_5_1 accepts
            rollToUpgradingThenNone(cluster, UPGRADE_FILES, "DSE_5_1", null);
        }
    }
}
