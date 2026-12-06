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

package org.apache.cassandra.db;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

public class Dse51SystemTablesTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /** {@code system.local} and {@code system.peers} record the five columns as dropped, with their types. */
    @Test
    public void theLocalAndPeersTablesRecordTheColumnsDse51AddsAsDropped()
    {
        assertThat(Dse51SystemTables.COLUMNS.keySet())
        .containsExactly("workload", "workloads", "graph", "dse_version", "server_id");
        for (TableMetadata table : new TableMetadata[]{ SystemKeyspace.Local, SystemKeyspace.LegacyPeers })
        {
            for (Map.Entry<String, AbstractType<?>> column : Dse51SystemTables.COLUMNS.entrySet())
            {
                DroppedColumn dropped = table.droppedColumns.get(ByteBufferUtil.bytes(column.getKey()));
                assertThat(dropped).as("%s in %s", column.getKey(), table).isNotNull();
                assertThat(dropped.column.type).isEqualTo(column.getValue());
                assertThat(dropped.droppedTime).isEqualTo(Long.MAX_VALUE);
            }
        }
        assertThat(SystemKeyspace.PeersV2.droppedColumns).isEmpty();
    }

    /** The types are those of the headers of the compacted system.local and system.peers sstables DSE 5.1.51 wrote. */
    @Test
    public void theTypesAreThoseDse51Wrote() throws IOException
    {
        Path dump = DseFixtures.ROOT.resolve("system").resolve("dse-5.1.51").resolve("sstablemetadata-compacted.txt");
        int headers = 0;
        for (String line : Files.readAllLines(dump))
        {
            if (!line.startsWith("RegularColumns: {"))
                continue;
            Map<String, String> types = new HashMap<>();
            for (String column : line.substring("RegularColumns: {".length(), line.length() - 1).split(", "))
            {
                int colon = column.indexOf(':');
                types.put(column.substring(0, colon), column.substring(colon + 1));
            }
            for (Map.Entry<String, AbstractType<?>> column : Dse51SystemTables.COLUMNS.entrySet())
                assertThat(types.get(column.getKey())).as(column.getKey()).isEqualTo(column.getValue().toString());
            headers++;
        }
        assertThat(headers).isEqualTo(2);
    }
}
