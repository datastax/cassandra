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

package org.apache.cassandra.service;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.MBeanWrapper;

import static org.apache.cassandra.net.MessagingServiceMBeanImpl.MBEAN_NAME;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * In a tool or a client the guards of the DSE 6 upgrade see no peer and never create the messaging service. A class of
 * its own: any other test of the JVM may create the messaging service.
 */
public class DseUpgradeGuardsWithoutMessagingTest
{
    @BeforeClass
    public static void init()
    {
        DatabaseDescriptor.toolInitialization();
    }

    @Test
    public void theGuardsDoNotCreateTheMessagingServiceInATool()
    {
        InternodeCompatibilityMode modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        try
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
            assertThat(DseUpgradeGuards.upgradeInProgress()).isFalse();
            assertThat(DseUpgradeGuards.knownDsePeers()).isEmpty();
            DseUpgradeGuards.refuseWhileUpgrading("decommission");
            DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
            assertThat(DseUpgradeGuards.pre40Peers()).isEmpty();
            assertThat(MBeanWrapper.instance.isRegistered(MBEAN_NAME)).isFalse();

            // the check above sees the messaging service once it exists
            assertThat(MessagingService.instance()).isNotNull();
            assertThat(MBeanWrapper.instance.isRegistered(MBEAN_NAME)).isTrue();
        }
        finally
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        }
    }
}
