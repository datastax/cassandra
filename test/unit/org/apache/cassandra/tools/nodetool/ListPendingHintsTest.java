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

package org.apache.cassandra.tools.nodetool;

import java.util.Collections;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.FailureDetectorMBean;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;

public class ListPendingHintsTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Exception
    {
        requireNetwork();
        startJMXServer();
    }

    @Test
    public void testNoPendingHints()
    {
        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("listpendinghints");
        tool.assertOnCleanExit();
        assertThat(tool.getStdout()).contains("This node does not have any pending hints");
    }

    @Test
    public void testHintsForHostNotInRing()
    {
        UUID hostId = UUID.randomUUID();
        // host id, address, rack, DC, status, total files
        assertThat(listedRow(hostId)).startsWith(hostId.toString(), "Unknown", "Unknown", "Unknown", "Unknown", "1");
    }

    @Test
    public void testHintsForHostInRing()
    {
        UUID hostId = StorageService.instance.getLocalHostUUID();
        InetAddressAndPort address = FBUtilities.getBroadcastAddressAndPort();
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        String status = ((FailureDetectorMBean) FailureDetector.instance).getSimpleStatesWithPort()
                                                                         .getOrDefault(address.toString(), "Unknown");
        assertThat(listedRow(hostId)).startsWith(hostId.toString(),
                                                 address.getHostAddressAndPort(),
                                                 snitch.getRack(address),
                                                 snitch.getDatacenter(address),
                                                 status,
                                                 "1");
    }

    /**
     * Writes one hint for the given host into a closed hints file, with dispatch paused, and returns the columns of
     * the row nodetool lists for it.
     */
    private String[] listedRow(UUID hostId)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        DataStorageSpec.IntMebibytesBound maxHintsFileSize = DatabaseDescriptor.getRawConfig().max_hints_file_size;
        boolean wasPaused = HintsService.instance.isDispatchPaused();
        HintsService.instance.pauseDispatch();
        try
        {
            // a file limit of 0 closes the hints file after its first hint, which queues it for dispatch
            DatabaseDescriptor.getRawConfig().max_hints_file_size = new DataStorageSpec.IntMebibytesBound(0);
            Mutation mutation = new RowUpdateBuilder(currentTableMetadata(), 0, 0).add("v", 0).build();
            HintsService.instance.write(hostId, Hint.create(mutation, Clock.Global.currentTimeMillis()));
            HintsService.instance.flushAndFsyncBlockingly(Collections.singleton(hostId));

            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("listpendinghints");
            tool.assertOnCleanExit();
            for (String line : tool.getStdout().split("\n"))
            {
                if (line.startsWith(hostId.toString()))
                    return line.split("\\s+");
            }
            throw new AssertionError("No row for " + hostId + " in:\n" + tool.getStdout());
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().max_hints_file_size = maxHintsFileSize;
            HintsService.instance.deleteAllHints();
            if (!wasPaused)
                HintsService.instance.resumeDispatch();
        }
    }
}
