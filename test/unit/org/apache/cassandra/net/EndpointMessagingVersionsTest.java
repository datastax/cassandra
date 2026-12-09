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

package org.apache.cassandra.net;

import java.net.InetAddress;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.assertj.core.api.Assertions.assertThat;

public class EndpointMessagingVersionsTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /**
     * setUnlessHigher sets an unknown or lower version and updates the cluster minimum; it keeps a higher one without
     * touching the minimum.
     */
    @Test
    public void setUnlessHigherNeverLowersAKnownVersion() throws Exception
    {
        EndpointMessagingVersions versions = new EndpointMessagingVersions();
        InetAddressAndPort peer = InetAddressAndPort.getByAddressOverrideDefaults(InetAddress.getByName("127.0.0.31"),
                                                                                   7000);
        versions.setUnlessHigher(peer, VERSION_40);
        assertThat(versions.getRaw(peer)).isEqualTo(VERSION_40);
        assertThat(versions.minClusterVersion).isEqualTo(VERSION_40);

        versions.setUnlessHigher(peer, current_version);
        assertThat(versions.getRaw(peer)).isEqualTo(current_version);
        assertThat(versions.minClusterVersion).isEqualTo(current_version);

        // keeping the higher version leaves the minimum as another update wrote it
        versions.minClusterVersion = VERSION_40;
        versions.setUnlessHigher(peer, VERSION_40);
        assertThat(versions.getRaw(peer)).isEqualTo(current_version);
        assertThat(versions.minClusterVersion).isEqualTo(VERSION_40);

        // set, unlike setUnlessHigher, lowers it, and updates the minimum
        versions.minClusterVersion = current_version;
        versions.set(peer, VERSION_40);
        assertThat(versions.getRaw(peer)).isEqualTo(VERSION_40);
        assertThat(versions.minClusterVersion).isEqualTo(VERSION_40);
    }
}
