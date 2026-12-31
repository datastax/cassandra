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

package org.apache.cassandra.schema;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.nodes.NodesPersistence;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.STORAGE_COMPATIBILITY_MODE_ALLOW_DDL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node started in the DSE 5.1 mode runs the writers of the local system tables (system.local, peers, peer_events,
 * compaction_history, paxos, batches, prepared_statements, sstable_activity, size_estimates, a TRUNCATE) and
 * flushes: every sstable of a table of the {@code system} keyspace DSE 5.1.51 has holds only columns DSE 5.1 has,
 * with its types, and its key and clustering types, so that DSE 5.1, which refuses an sstable naming a column its
 * table lacks, starts on them after a rollback in place. DSE 5.1.51's tables are those of its
 * {@code system_schema.columns}, as a DSE 5.1.51 node wrote them ({@link Dse51Fixtures#schemaDataDirectory()}). The
 * replicated system keyspaces, which this test's node does not create, keep DSE 5.1's definitions in the mode
 * ({@code DseSystemKeyspaces}).
 */
public class Dse51FlushedSystemTablesTest extends DseFlushedSystemTablesTestBase
{
    // not system_schema: the keyspace of the test is written with this release's schema columns, while the schema
    // rows of an upgraded node are those DSE 5.1 wrote, under the schema freeze; DseSystemTablesTest checks that the
    // start writes no schema row
    private static final Set<String> KEYSPACES = Set.of(SchemaConstants.SYSTEM_KEYSPACE_NAME);

    private static WithProperties allowDdl;

    @BeforeClass
    public static void setUpClass()
    {
        // the schema is frozen in the mode: the table of the test and its TRUNCATE need the property
        allowDdl = new WithProperties().set(STORAGE_COMPATIBILITY_MODE_ALLOW_DDL, true);
        Config config = DatabaseDescriptor.loadConfig();
        config.storage_compatibility_mode = StorageCompatibilityMode.DSE_5_1;
        config.paxos_variant = Config.PaxosVariant.v1;
        config.uuid_sstable_identifiers_enabled = false;
        config.sstable.selected_format = BigFormat.NAME;
        DatabaseDescriptor.daemonInitialization(() -> config);
        CQLTester.setUpClass();
    }

    @AfterClass
    public static void clearAllowDdl()
    {
        allowDdl.close();
    }

    @Test
    public void flushedSystemTablesHaveDse51sColumnsAndKeyTypes() throws Throwable
    {
        Map<String, DseTable> dse = dse51Tables();
        assertThat(dse).containsKeys("system.local", "system.paxos", "system.batches", "system.compaction_history");

        // what the start wrote
        assertFlushedAsDseDefines(dse, KEYSPACES, Dse51Fixtures.SSTABLE_VERSION);

        runTheWriters();

        Set<String> checked = assertFlushedAsDseDefines(dse, KEYSPACES, Dse51Fixtures.SSTABLE_VERSION);
        assertThat(checked).containsAll(WRITTEN);
        // system.local, flushed without its port columns, is read back with the configured ports
        assertThat(new NodesPersistence().loadLocal().getBroadcastAddressAndPort())
        .isEqualTo(FBUtilities.getBroadcastAddressAndPort());
    }

    /**
     * DSE 5.1 defines {@code system."IndexInfo"} as a compact table whose {@code value} is of type {@code empty}: its
     * flushed and compacted sstables record that type, and their empty values read back.
     */
    @Test
    public void indexInfoIsWrittenWithDse51sEmptyValue() throws Throwable
    {
        Map<String, DseTable> dse = dse51Tables();
        assertThat(dse.get("system.IndexInfo").columns).containsEntry("value", "empty");
        ColumnFamilyStore indexInfo = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME)
                                              .getColumnFamilyStore(SystemKeyspace.BUILT_INDEXES);
        indexInfo.disableAutoCompaction();
        for (String index : List.of("i1", "i2"))
        {
            execute("INSERT INTO system.\"IndexInfo\" (table_name, index_name, value) VALUES ('ks', ?, 0x)", index);
            indexInfo.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        }
        assertThat(assertFlushedAsDseDefines(dse, KEYSPACES, Dse51Fixtures.SSTABLE_VERSION))
        .contains("system.IndexInfo");
        indexInfo.forceMajorCompaction();
        assertThat(indexInfo.getLiveSSTables()).hasSize(1);
        assertThat(assertFlushedAsDseDefines(dse, KEYSPACES, Dse51Fixtures.SSTABLE_VERSION))
        .contains("system.IndexInfo");
        assertRows(execute("SELECT index_name, value FROM system.\"IndexInfo\" WHERE table_name = 'ks'"),
                   row("i1", ByteBufferUtil.EMPTY_BYTE_BUFFER), row("i2", ByteBufferUtil.EMPTY_BYTE_BUFFER));
    }

    /** The tables of DSE 5.1.51's {@link #KEYSPACES}, from the rows of its {@code system_schema.columns}. */
    private static Map<String, DseTable> dse51Tables() throws IOException
    {
        Dse51Fixtures fixtures = DseFixtures.dse51();
        Path schema = fixtures.schemaDataDirectory().resolve(SchemaConstants.SCHEMA_KEYSPACE_NAME);
        Path directory = fixtures.tableDirectory(schema, SchemaKeyspaceTables.COLUMNS);
        TableMetadata columns = SchemaKeyspace.metadata().tables.getNullable(SchemaKeyspaceTables.COLUMNS)
                                                                .unbuild()
                                                                .partitioner(Murmur3Partitioner.instance)
                                                                .build();
        List<Path> dataFiles;
        try (Stream<Path> files = Files.list(directory))
        {
            dataFiles = files.filter(f -> f.toString().endsWith("-Data.db")).collect(Collectors.toList());
        }
        assertThat(dataFiles).isNotEmpty();
        // the key and clustering columns by position
        Map<String, Map<Integer, String>> partitionKeys = new HashMap<>();
        Map<String, Map<Integer, String>> clusterings = new HashMap<>();
        Map<String, DseTable> tables = new HashMap<>();
        for (Path data : dataFiles)
        {
            Descriptor descriptor = Descriptor.fromFileWithComponent(new File(data), columns.keyspace,
                                                                     columns.name).left;
            SSTableReader sstable = SSTableReader.openNoValidation(null, descriptor,
                                                                   TableMetadataRef.forOfflineTools(columns));
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        String keyspace = UTF8Type.instance.compose(partition.partitionKey().getKey());
                        while (partition.hasNext())
                        {
                            Unfiltered unfiltered = partition.next();
                            if (!KEYSPACES.contains(keyspace) || !unfiltered.isRow())
                                continue;
                            Row row = (Row) unfiltered;
                            String table = keyspace + '.' + UTF8Type.instance.compose(row.clustering().bufferAt(0));
                            String column = UTF8Type.instance.compose(row.clustering().bufferAt(1));
                            String kind = UTF8Type.instance.compose(cell(row, columns, "kind").buffer());
                            String type = UTF8Type.instance.compose(cell(row, columns, "type").buffer());
                            int position = Int32Type.instance.compose(cell(row, columns, "position").buffer());
                            DseTable dseTable = tables.computeIfAbsent(table, t -> new DseTable());
                            if ("partition_key".equals(kind))
                                partitionKeys.computeIfAbsent(table, t -> new TreeMap<>()).put(position, type);
                            else if ("clustering".equals(kind))
                                clusterings.computeIfAbsent(table, t -> new TreeMap<>()).put(position, type);
                            else
                                dseTable.columns.put(column, type);
                        }
                    }
                }
            }
            finally
            {
                sstable.selfRef().release();
            }
        }
        tables.forEach((name, table) -> {
            Map<Integer, String> key = partitionKeys.get(name);
            assertThat(key).as(name + " partition key").isNotEmpty();
            table.partitionKey = key.size() == 1 ? key.values().iterator().next()
                                                 : "tuple<" + String.join(", ", key.values()) + '>';
            table.clustering.addAll(clusterings.getOrDefault(name, Map.of()).values());
        });
        return tables;
    }

    private static Cell<?> cell(Row row, TableMetadata metadata, String column)
    {
        Cell<?> cell = row.getCell(metadata.getColumn(ColumnIdentifier.getInterned(column, true)));
        assertThat(cell).as("%s of %s", column, row.clustering().toString(metadata)).isNotNull();
        return cell;
    }

    @Test
    public void queriesSeeDsesSystemTables() throws Throwable
    {
        assertQueriesSeeDsesSystemTables();
    }
}
