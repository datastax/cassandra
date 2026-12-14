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
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

public class Dse51SystemTablesTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /**
     * The definitions of {@code system.local} and {@code system.peers} omit the five from their regular and dropped
     * columns. A reader of either table takes the five as dropped regular columns of their types; no other table does.
     */
    @Test
    public void theFiveAreReadAsDroppedColumnsOfBothTablesOnly()
    {
        assertThat(Dse51SystemTables.COLUMNS.keySet())
        .containsExactly("workload", "workloads", "graph", "dse_version", "server_id");
        assertThat(Dse51SystemTables.DSE6_COLUMNS.keySet())
        .containsExactly("jmx_port", "native_transport_address", "native_transport_port", "native_transport_port_ssl",
                         "storage_port", "storage_port_ssl", "last_nodesync_checkpoint_time");
        Map<String, AbstractType<?>> all = new LinkedHashMap<>(Dse51SystemTables.COLUMNS);
        all.putAll(Dse51SystemTables.DSE6_COLUMNS);
        for (TableMetadata table : new TableMetadata[]{ SystemKeyspace.Local, SystemKeyspace.LegacyPeers })
        {
            for (Map.Entry<String, AbstractType<?>> column : all.entrySet())
            {
                ByteBuffer name = UTF8Type.instance.decompose(column.getKey());
                assertThat(table.getColumn(name)).as("%s in %s", column.getKey(), table).isNull();
                assertThat(table.droppedColumns).as("%s in %s", column.getKey(), table).doesNotContainKey(name);
                ColumnMetadata dropped = Dse51SystemTables.droppedColumn(table, name);
                assertThat(dropped).as("%s in %s", column.getKey(), table).isNotNull();
                assertThat(dropped.kind).isEqualTo(ColumnMetadata.Kind.REGULAR);
                assertThat(dropped.isDropped()).isTrue();
                assertThat(dropped.type).isEqualTo(column.getValue());
                assertThat(Dse51SystemTables.droppedColumn(table, name, column.getValue())).isEqualTo(dropped);
                AbstractType<?> otherType = column.getValue() == Int32Type.instance ? UTF8Type.instance
                                                                                    : Int32Type.instance;
                assertThat(Dse51SystemTables.droppedColumn(table, name, otherType)).isNull();
            }
            assertThat(Dse51SystemTables.droppedColumn(table, UTF8Type.instance.decompose("rpc_address"))).isNull();
        }
        assertThat(SystemKeyspace.Local.droppedColumns.keySet())
        .containsExactly(UTF8Type.instance.decompose("thrift_version"));
        assertThat(SystemKeyspace.LegacyPeers.droppedColumns).isEmpty();
        assertThat(Dse51SystemTables.droppedColumn(SystemKeyspace.PeersV2, UTF8Type.instance.decompose("dse_version")))
        .isNull();
    }

    /**
     * The CQL of both tables with their internals ({@code DESCRIBE ... WITH INTERNALS}) does not name the five; it
     * lists {@code thrift_version} for {@code system.local}.
     */
    @Test
    public void theCqlWithInternalsDoesNotNameTheFive()
    {
        for (TableMetadata table : new TableMetadata[]{ SystemKeyspace.Local, SystemKeyspace.LegacyPeers })
        {
            String cql = table.toCqlString(true, false);
            for (String column : Dse51SystemTables.COLUMNS.keySet())
                assertThat(cql).as("%s in %s", column, table).doesNotContain(column);
        }
        assertThat(SystemKeyspace.Local.toCqlString(true, false))
        .contains("DROPPED COLUMN RECORD thrift_version text USING TIMESTAMP " + Long.MAX_VALUE);
        assertThat(SystemKeyspace.LegacyPeers.toCqlString(true, false)).doesNotContain("DROPPED COLUMN RECORD");
    }

    /**
     * Without a DSE mode, the system.local and system.peers sstables DSE 5.1.51 flushed, whose headers name the five,
     * are read without a cell of the five.
     */
    @Test
    public void theSSTablesDse51WroteAreReadWithoutTheCellsOfTheFive() throws IOException
    {
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try
        {
            Dse51Fixtures fixtures = DseFixtures.dse51();
            Path flushed = fixtures.systemSSTables(false);
            int namingTheFive = 0;
            int cells = 0;
            for (TableMetadata table : new TableMetadata[]{ SystemKeyspace.Local, SystemKeyspace.LegacyPeers })
            {
                List<Path> dataFiles;
                try (Stream<Path> files = Files.list(fixtures.tableDirectory(flushed, table.name)))
                {
                    dataFiles = files.filter(f -> f.toString().endsWith("-Data.db")).collect(Collectors.toList());
                }
                for (Path data : dataFiles)
                {
                    Descriptor descriptor = Descriptor.fromFileWithComponent(new File(data), table.keyspace,
                                                                             table.name).left;
                    // the partitioner of the DSE node that wrote them, not the one of this test
                    TableMetadata written = table.unbuild().partitioner(Murmur3Partitioner.instance).build();
                    SSTableReader sstable = SSTableReader.openNoValidation(null, descriptor,
                                                                           TableMetadataRef.forOfflineTools(written));
                    try (ISSTableScanner scanner = sstable.getScanner())
                    {
                        if (sstable.header.columns().regulars.stream()
                                   .anyMatch(c -> Dse51SystemTables.COLUMNS.containsKey(c.name.toString())))
                            namingTheFive++;
                        while (scanner.hasNext())
                        {
                            try (UnfilteredRowIterator partition = scanner.next())
                            {
                                while (partition.hasNext())
                                {
                                    Unfiltered unfiltered = partition.next();
                                    if (!unfiltered.isRow())
                                        continue;
                                    for (Cell<?> cell : ((Row) unfiltered).cells())
                                    {
                                        String column = cell.column().name.toString();
                                        assertThat(Dse51SystemTables.COLUMNS).as("%s", data)
                                                                             .doesNotContainKey(column);
                                        cells++;
                                    }
                                }
                            }
                        }
                    }
                    finally
                    {
                        sstable.selfRef().release();
                    }
                }
            }
            assertThat(namingTheFive).isPositive();
            assertThat(cells).isPositive();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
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
