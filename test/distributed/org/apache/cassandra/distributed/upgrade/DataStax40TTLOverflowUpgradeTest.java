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

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.upgrade.MixedModeTTLOverflowUpgradeTestBase.Step;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.MixedModeTTLOverflowUpgradeTestBase.createTables;
import static org.apache.cassandra.distributed.upgrade.MixedModeTTLOverflowUpgradeTestBase.verify;

/**
 * The TTL overflow limit along the upgrade procedure from DataStax 4.0: 2038 until a node runs in NONE.
 */
public class DataStax40TTLOverflowUpgradeTest extends DataStax40UpgradeTestBase
{
    @Test
    public void testTTLOverflowForward() throws Throwable
    {
        Version v40 = dataStax40Version();
        try (UpgradeableCluster cluster = init(clusterBuilder(2, v40).start()))
        {
            createTables(cluster);
            verify(Step.NODE1_PREV_NODE2_PREV, cluster, true);

            restart(cluster, 1, CURRENT_VERSION, "HCD_1");
            verify(Step.NODE1_40_NODE2_PREV, cluster, true);
            restart(cluster, 2, CURRENT_VERSION, "HCD_1");
            verify(Step.NODE1_40_NODE2_40, cluster, true);

            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            verify(Step.NODE1_UPGRADING_NODE2_40, cluster, true);
            restart(cluster, 2, CURRENT_VERSION, "UPGRADING");
            verify(Step.NODE1_UPGRADING_NODE2_UPGRADING, cluster, true);

            restart(cluster, 1, CURRENT_VERSION, "NONE");
            verify(Step.NODE1_NONE_NODE2_UPGRADING, cluster, false, true);
            restart(cluster, 2, CURRENT_VERSION, "NONE");
            verify(Step.NODE1_NONE_NODE2_NONE, cluster, false);
        }
    }
}
