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

import java.util.ArrayList;
import java.util.List;

import io.airlift.airline.Arguments;
import io.airlift.airline.Command;
import org.apache.cassandra.tools.NodeProbe;
import org.apache.cassandra.tools.NodeTool;

import static com.google.common.base.Preconditions.checkArgument;

@Command(name = "rebuild_view",
         description = "Build materialized views of a table again from this node's base data, " +
                       "without removing their rows")
public class RebuildView extends NodeTool.NodeToolCmd
{
    @Arguments(usage = "<keyspace> <table> [<view>...]",
               description = "The keyspace and table, then the views to build again (all of the table's by default)")
    private List<String> args = new ArrayList<>();

    @Override
    public void execute(NodeProbe probe)
    {
        checkArgument(args.size() >= 2, "rebuild_view requires keyspace and table name arguments");
        List<String> views = new ArrayList<>(args.subList(2, args.size()));
        probe.output().out.println(probe.rebuildView(args.get(0), args.get(1), views));
    }
}
