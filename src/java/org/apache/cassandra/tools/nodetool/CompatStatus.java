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

import java.io.PrintStream;
import java.util.Map;
import java.util.TreeMap;

import io.airlift.airline.Command;
import org.apache.cassandra.tools.NodeProbe;
import org.apache.cassandra.tools.NodeTool;

/**
 * Shows the storage compatibility mode the node runs with, the DSE peers it sees in gossip or has identified by a
 * handshake, and the requests it refused because of the upgrade from DataStax Enterprise 6.
 */
@Command(name = "compatstatus", description = "Print the storage compatibility mode, the DSE peers and the requests " +
                                              "refused during the upgrade from DSE")
public class CompatStatus extends NodeTool.NodeToolCmd
{
    @Override
    protected void execute(NodeProbe probe)
    {
        PrintStream out = probe.output().out;
        out.printf("Storage compatibility mode   : %s%n", probe.getStorageCompatibilityMode());
        Map<String, String> dsePeers = new TreeMap<>(probe.getDsePeers());
        out.printf("DSE peers                    : %d%n", dsePeers.size());
        for (Map.Entry<String, String> e : dsePeers.entrySet())
            out.printf("  %-45s %s%n", e.getKey(), e.getValue());

        Map<String, Long> refusals = probe.getDseCompatRefusals();
        long total = 0;
        for (long count : refusals.values())
            total += count;
        out.printf("Requests refused (upgrade)   : %d%n", total);
        for (Map.Entry<String, Long> e : refusals.entrySet())
            out.printf("  %-45s %d%n", e.getKey(), e.getValue());
    }
}
