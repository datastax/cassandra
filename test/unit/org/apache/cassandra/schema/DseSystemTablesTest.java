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

import java.util.Comparator;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.io.sstable.SSTableIdFactory;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.nodes.LocalInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.nodes.NodesPersistence;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The local system tables a node in a DSE mode writes as DSE 6.9.26 and DSE 5.1.51 define them
 * ({@code test/data/dse-compat/schema/dse-6.9.26/describe-schema.txt}, {@link Dse51FlushedSystemTablesTest}):
 * {@code compaction_history} and {@code peer_events} with uuid where this software has timeuuid, {@code system.local}
 * without the port columns, and no schema rows of its own for the local system keyspaces.
 */
public class DseSystemTablesTest extends CQLTester
{
    private static final Set<String> PORT_COLUMNS = Set.of("broadcast_port", "listen_port", "rpc_port");
    /** The modes a node of a DSE cluster switches to after the DSE modes. */
    private static final StorageCompatibilityMode[] NOT_DSE = { StorageCompatibilityMode.UPGRADING,
                                                                StorageCompatibilityMode.NONE };

    private StorageCompatibilityMode modeBefore;

    @Before
    public void rememberMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        SchemaKeyspace.saveSystemKeyspacesSchema();
    }

    @Test
    public void compactionHistoryAndPeerEventsHaveDseDefinitionsInTheDseModesOnly()
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            Tables tables = SystemKeyspace.metadata().tables;
            TableMetadata history = tables.getNullable(SystemKeyspace.COMPACTION_HISTORY);
            ColumnMetadata hintsDropped = tables.getNullable(SystemKeyspace.LEGACY_PEER_EVENTS)
                                           .getColumn(ByteBufferUtil.bytes("hints_dropped"));
            if (mode.isDse())
            {
                assertThat(history.partitionKeyType).as(mode.name()).isEqualTo(UUIDType.instance);
                assertThat(history.getColumn(ByteBufferUtil.bytes("compaction_properties"))).as(mode.name()).isNull();
                assertThat(hintsDropped.type)
                    .as(mode.name())
                    .isEqualTo(MapType.getInstance(UUIDType.instance, Int32Type.instance, true));
            }
            else
            {
                assertThat(history.partitionKeyType).as(mode.name()).isEqualTo(TimeUUIDType.instance);
                assertThat(hintsDropped.type)
                    .as(mode.name())
                    .isEqualTo(MapType.getInstance(TimeUUIDType.instance, Int32Type.instance, true));
            }
        }
    }

    @Test
    public void localIsFlushedWithoutThePortColumnsInTheDseModes()
    {
        ColumnFamilyStore local = ColumnFamilyStore.getIfExists(SchemaConstants.SYSTEM_KEYSPACE_NAME,
                                                                SystemKeyspace.LOCAL);
        local.disableAutoCompaction();
        try
        {
            NodesPersistence persistence = new NodesPersistence();
            LocalInfo info = persistence.loadLocal();
            // DSE_5_1's: Dse51FlushedSystemTablesTest. A node is in its mode from its start; this test switches to it
            // at runtime, so the saves of system.local queued before the switch (the schema version of the schema
            // changes CQLTester makes around each test, saved asynchronously with the columns of NONE) must land
            // before the flush that leaves earlier writes in their own sstable
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
            Nodes.getInstance().awaitInflightUpdateCompletion();
            local.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

            persistence.saveLocal(info);
            assertThat(flushedColumns(local)).doesNotContainAnyElementsOf(PORT_COLUMNS).contains("broadcast_address");
            // read back with the configured ports
            assertThat(persistence.loadLocal().getBroadcastAddressAndPort())
            .isEqualTo(info.getBroadcastAddressAndPort());

            for (StorageCompatibilityMode mode : NOT_DSE)
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                persistence.saveLocal(info);
                assertThat(flushedColumns(local)).as(mode.name()).containsAll(PORT_COLUMNS);
            }
        }
        finally
        {
            local.enableAutoCompaction();
        }
    }

    @Test
    public void schemaRowsOfLocalKeyspacesAreNotWrittenInTheDseModes()
    {
        String select = "SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = 'system'";
        // the save writes at FBUtilities.timestampMicros() + 1: the deletion is before it
        String delete = "DELETE FROM system_schema.keyspaces USING TIMESTAMP ? WHERE keyspace_name = 'system'";
        Keyspace schema = Keyspace.open(SchemaConstants.SCHEMA_KEYSPACE_NAME);
        ColumnFamilyStore keyspaces = schema.getColumnFamilyStore(SchemaKeyspaceTables.KEYSPACES);
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                            StorageCompatibilityMode.DSE_5_1 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            executeInternal(delete, FBUtilities.timestampMicros());
            for (ColumnFamilyStore cfs : schema.getColumnFamilyStores())
                cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            SchemaKeyspace.saveSystemKeyspacesSchema();
            assertThat(executeInternal(select).isEmpty()).as(mode.name()).isTrue();
            // no row at all reaches system_schema
            for (ColumnFamilyStore cfs : schema.getColumnFamilyStores())
                assertThat(cfs.getTracker().getView().getCurrentMemtable().isClean())
                .as(mode + " " + cfs.name)
                .isTrue();
        }

        for (StorageCompatibilityMode mode : NOT_DSE)
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            executeInternal(delete, FBUtilities.timestampMicros());
            keyspaces.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            SchemaKeyspace.saveSystemKeyspacesSchema();
            assertThat(keyspaces.getTracker().getView().getCurrentMemtable().isClean()).as(mode.name()).isFalse();
            assertThat(executeInternal(select).isEmpty()).as(mode.name()).isFalse();
        }
    }

    /** The regular columns of the sstable a flush of {@code cfs} writes now. */
    private static Set<String> flushedColumns(ColumnFamilyStore cfs)
    {
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        SSTableReader newest = cfs.getLiveSSTables().stream()
                                  .max(Comparator.comparing(s -> s.descriptor.id, SSTableIdFactory.COMPARATOR))
                                  .get();
        return newest.header.columns().regulars.stream()
                                               .map(c -> c.name.toString())
                                               .collect(Collectors.toSet());
    }
}
