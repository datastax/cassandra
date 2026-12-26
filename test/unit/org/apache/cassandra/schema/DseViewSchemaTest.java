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
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.view.DseFormatViews;
import org.apache.cassandra.db.view.ViewColumns;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseViewsNode;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The views of DSE 6.7's format a DSE node stored in its {@code system_schema}: their hidden and required columns load
 * into the metadata and are written back as DSE wrote them, and the start check accepts them; schema updates of a
 * keyspace without such views never touch {@code hidden_columns}.
 */
public class DseViewSchemaTest
{
    private static StorageCompatibilityMode mode;

    @BeforeClass
    public static void setUp()
    {
        ServerTestUtils.daemonInitialization();
        // DSE's default partitioner, as in the sstables
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServer();
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @Before
    public void clearSchemaTables()
    {
        SchemaKeyspace.truncate();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        SchemaKeyspace.truncate();
    }

    @Test
    public void testDse68() throws IOException
    {
        testDseViews(DseViewsNode.DSE_6_8_66, StorageCompatibilityMode.DSE_6_8);
    }

    @Test
    public void testDse69() throws IOException
    {
        testDseViews(DseViewsNode.DSE_6_9_26, StorageCompatibilityMode.DSE_6_9);
    }

    private static void testDseViews(DseViewsNode node, StorageCompatibilityMode dseMode) throws IOException
    {
        loadSchemaTables(node);

        KeyspaceMetadata keyspace = SchemaKeyspace.fetchNonSystemKeyspaces().getNullable("v");
        assertHiddenColumns(keyspace, "t1_v", ".v", true);
        assertHiddenColumns(keyspace, "t1_keyonly", ".a", false, ".b", false, ".s", false, ".v", false);
        assertHiddenColumns(keyspace, "t1_filt", ".a", true);
        assertHiddenColumns(keyspace, "t1_filt_sel");
        assertThat(column(keyspace, "t1_filt_sel", "a").isRequiredForLiveness()).isTrue();
        assertHiddenColumns(keyspace, "t1_two", ".a", true, ".v", true);
        assertHiddenColumns(keyspace, "t2_keyonly", ".d", false, ".du", false, ".fl", false, ".fu", false, ".l", false,
                            ".ld", false, ".m", false,
                            ".s", false, ".si", false, ".st", false, ".ti", false, ".tm", false, ".u", false);
        assertThat(column(keyspace, "t2_keyonly", ".l").isComplex()).isTrue();
        assertThat(column(keyspace, "t2_keyonly", ".u").isComplex()).isTrue();
        // tadd got n after its views: DSE added .n
        assertHiddenColumns(keyspace, "tadd_sub", ".a", false, ".n", false);
        assertHiddenColumns(keyspace, "t2_ti", ".ti", true);
        if (dseMode == StorageCompatibilityMode.DSE_6_9)
            assertHiddenColumns(keyspace, "t3_k", ".a", false, ".e", false);
        assertThat(keyspace.views.getNullable("lt_v").version).isEqualTo(ViewMetadata.Version.V0);
        assertHiddenColumns(keyspace, "lt_keyonly");

        // the stored columns are those DSE derives
        for (ViewMetadata view : keyspace.views)
        {
            if (view.isDseFormat())
                assertThat(ViewColumns.create(keyspace.tables.getNullable(view.baseTableName), view).differingColumns())
                    .describedAs(view.name())
                    .isEmpty();
        }

        // the rows of the views in DSE's format are written back as DSE wrote them
        Set<String> dseRows = viewRows(keyspace);
        SchemaKeyspace.truncate();
        SchemaKeyspace.makeCreateKeyspaceMutation(keyspace, FBUtilities.timestampMicros()).build().apply();
        assertThat(viewRows(keyspace)).isEqualTo(dseRows);
        assertThat(SchemaKeyspace.fetchNonSystemKeyspaces().getNullable("v")).isEqualTo(keyspace);
    }

    /**
     * The rows of the views of DSE 6.7's format in {@code views}, {@code columns} and {@code hidden_columns}, without
     * the table options.
     */
    private static Set<String> viewRows(KeyspaceMetadata keyspace)
    {
        Set<String> rows = new TreeSet<>();
        for (ViewMetadata view : keyspace.views)
        {
            if (!view.isDseFormat())
                continue;
            for (UntypedResultSet.Row row : executeInternal("SELECT base_table_id, base_table_name, where_clause, " +
                                                            "include_all_columns, version, id " +
                                                            "FROM system_schema.views " +
                                                            "WHERE keyspace_name = 'v' AND view_name = ?",
                                                            view.name()))
                rows.add(String.join(" ", view.name(), row.getUUID("base_table_id").toString(),
                                     row.getString("base_table_name"), row.getString("where_clause"),
                                     String.valueOf(row.getBoolean("include_all_columns")),
                                     String.valueOf(row.getInt("version")),
                                     row.getUUID("id").toString()));
            for (String table : new String[]{ "columns", "hidden_columns" })
            {
                for (UntypedResultSet.Row row : executeInternal("SELECT * FROM system_schema." + table +
                                                                " WHERE keyspace_name = 'v' AND table_name = ?",
                                                                view.name()))
                    rows.add(String.join(" ", table, view.name(), row.getString("column_name"),
                                         ByteBufferUtil.bytesToHex(row.getBytes("column_name_bytes")),
                                         row.getString("kind"),
                                         String.valueOf(row.getInt("position")),
                                         row.getString("type"),
                                         row.getString("clustering_order"),
                                         row.has("required_for_liveness")
                                         ? String.valueOf(row.getBoolean("required_for_liveness"))
                                         : "null"));
            }
        }
        return rows;
    }

    private static void assertHiddenColumns(KeyspaceMetadata keyspace, String view, Object... namesAndRequired)
    {
        ViewMetadata metadata = keyspace.views.getNullable(view);
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < namesAndRequired.length; i += 2)
            expected.add(namesAndRequired[i] + (Boolean.TRUE.equals(namesAndRequired[i + 1]) ? " required" : ""));
        List<String> hidden = new ArrayList<>();
        for (ColumnMetadata column : metadata.metadata.columns())
        {
            if (column.isHidden())
                hidden.add(column.name + (column.isRequiredForLiveness() ? " required" : ""));
        }
        assertThat(hidden).describedAs(view).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(metadata.version).isEqualTo(expected.isEmpty() && view.startsWith("lt")
                                               ? ViewMetadata.Version.V0
                                               : ViewMetadata.Version.V1);
    }

    private static ColumnMetadata column(KeyspaceMetadata keyspace, String view, String name)
    {
        return keyspace.views.getNullable(view).metadata.getColumn(ColumnIdentifier.getInterned(name, true));
    }

    @Test
    public void testStoredColumnProblems() throws IOException
    {
        loadSchemaTables(DseViewsNode.DSE_6_8_66);
        KeyspaceMetadata keyspace = SchemaKeyspace.fetchNonSystemKeyspaces().getNullable("v");
        TableMetadata base = keyspace.tables.getNullable("t1");
        ViewMetadata view = keyspace.views.getNullable("t1_two");

        TableMetadata.Builder withoutV = view.metadata.unbuild()
                                             .removeRegularOrStaticColumn(ColumnIdentifier.getInterned(".v", true));
        assertThat(ViewColumns.create(base, view.copy(withoutV.build())).differingColumns())
            .containsExactly(ColumnIdentifier.getInterned(".v", true));
        TableMetadata withDotV = base.unbuild().addRegularColumn(ColumnIdentifier.getInterned(".v", true),
                                                                 Int32Type.instance).build();
        assertThat(ViewColumns.create(withDotV, view).differingColumns())
            .containsExactly(ColumnIdentifier.getInterned(".v", true));

        ViewMetadata keyOnlyLists = keyspace.views.getNullable("t2_keyonly");
        TableMetadata.Builder blobList =
            keyOnlyLists.metadata.unbuild().removeRegularOrStaticColumn(ColumnIdentifier.getInterned(".l", true));
        blobList.addColumn(new ColumnMetadata("v",
                                              "t2_keyonly",
                                              ColumnIdentifier.getInterned(".l", true),
                                              BytesType.instance,
                                              ColumnMetadata.NO_POSITION,
                                              ColumnMetadata.Kind.REGULAR,
                                              null).withViewFlags(true, false));
        assertThat(ViewColumns.create(keyspace.tables.getNullable("t2"), keyOnlyLists.copy(blobList.build()))
                              .differingColumns())
            .containsExactly(ColumnIdentifier.getInterned(".l", true));

        // DSE adds no hidden column for a static column added to the base after the view
        ViewMetadata keyOnly = keyspace.views.getNullable("t1_keyonly");
        TableMetadata.Builder withoutS = keyOnly.metadata.unbuild()
                                                .removeRegularOrStaticColumn(ColumnIdentifier.getInterned(".s", true));
        assertThat(ViewColumns.create(base, keyOnly.copy(withoutS.build())).differingColumns()).isEmpty();
    }

    @Test
    public void testLoadRefusals() throws IOException
    {
        loadSchemaTables(DseViewsNode.DSE_6_8_66);
        executeInternal("INSERT INTO system_schema.hidden_columns (keyspace_name, table_name, column_name, " +
                        "clustering_order, column_name_bytes, kind, position, type, required_for_liveness) " +
                        "VALUES ('v', 't1_keyonly', 'k', 'none', 0x6b, 'regular', -1, 'int', false)");
        assertThatThrownBy(SchemaKeyspace::fetchNonSystemKeyspaces)
            .hasMessageContaining("The hidden column k of materialized view v.t1_keyonly " +
                                  "has the name of another of its columns");
        executeInternal("DELETE FROM system_schema.hidden_columns " +
                        "WHERE keyspace_name = 'v' AND table_name = 't1_keyonly' AND column_name = 'k'");

        executeInternal("UPDATE system_schema.hidden_columns SET kind = 'static' " +
                        "WHERE keyspace_name = 'v' AND table_name = 't1_keyonly' AND column_name = '.s'");
        assertThatThrownBy(SchemaKeyspace::fetchNonSystemKeyspaces)
            .hasMessageContaining("The hidden column .s of materialized view v.t1_keyonly isn't a regular column");
        executeInternal("UPDATE system_schema.hidden_columns SET kind = 'regular' " +
                        "WHERE keyspace_name = 'v' AND table_name = 't1_keyonly' AND column_name = '.s'");

        executeInternal("UPDATE system_schema.views SET version = 2 WHERE keyspace_name = 'v' AND view_name = 't1_v'");
        assertThatThrownBy(SchemaKeyspace::fetchNonSystemKeyspaces)
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining("Materialized view v.t1_v has version 2");
    }

    @Test
    public void testHiddenCellValidation() throws IOException
    {
        loadSchemaTables(DseViewsNode.DSE_6_9_26);
        KeyspaceMetadata keyspace = SchemaKeyspace.fetchNonSystemKeyspaces().getNullable("v");
        for (String name : new String[]{ "t2_keyonly", "t3_k" })
        {
            TableMetadata view = keyspace.views.getNullable(name).metadata;
            for (ColumnMetadata column : view.columns())
            {
                if (!column.isHidden())
                    continue;
                CellPath path = column.isComplex() ? CellPath.create(pathValue(column)) : null;
                update(view, BufferCell.live(column, 1, ByteBufferUtil.EMPTY_BYTE_BUFFER, path)).validate();
                Cell<?> withValue = BufferCell.live(column, 1, ByteBufferUtil.bytes(1), path);
                assertThatThrownBy(() -> update(view, withValue).validate()).isInstanceOf(MarshalException.class);
                if (column.type.isUDT() && column.isComplex())
                {
                    CellPath outOfRange =
                        CellPath.create(ByteBufferUtil.bytes((short) ((UserType) column.type).size()));
                    Cell<?> outOfRangeCell = BufferCell.live(column, 1, ByteBufferUtil.EMPTY_BYTE_BUFFER, outOfRange);
                    assertThatThrownBy(() -> update(view, outOfRangeCell).validate())
                        .isInstanceOf(MarshalException.class)
                        .hasMessageContaining("out of range");
                    Cell<?> withoutPath = BufferCell.live(column, 1, ByteBufferUtil.EMPTY_BYTE_BUFFER, null);
                    assertThatThrownBy(() -> update(view, withoutPath).validate()).isInstanceOf(MarshalException.class);
                }
            }
        }
    }

    // a row of the view at c = 1, k = 1 with the cell, as commit log replay validates it
    private static PartitionUpdate update(TableMetadata view, Cell<?> cell)
    {
        Row.Builder row = BTreeRow.unsortedBuilder();
        row.newRow(Clustering.make(ByteBufferUtil.bytes(1)));
        row.addCell(cell);
        return PartitionUpdate.singleRowUpdate(view,
                                               view.partitioner.decorateKey(ByteBufferUtil.bytes(1)),
                                               row.build());
    }

    private static ByteBuffer pathValue(ColumnMetadata column)
    {
        if (column.type.isUDT())
            return ByteBufferUtil.bytes((short) 0);
        if (column.type instanceof ListType)
            return ByteBuffer.wrap(TimeUUID.Generator.nextTimeUUIDAsBytes());
        return ((CollectionType<?>) column.type).nameComparator().fromString("1");
    }

    @Test
    public void testDroppedColumnsDeletedWithView() throws IOException
    {
        loadSchemaTables(DseViewsNode.DSE_6_8_66);
        KeyspaceMetadata keyspace = SchemaKeyspace.fetchNonSystemKeyspaces().getNullable("v");
        String dropped = "SELECT * FROM system_schema.dropped_columns " +
                         "WHERE keyspace_name = 'v' AND table_name = 'tg_sel'";
        assertThat(executeInternal(dropped).isEmpty()).isFalse();
        KeyspaceMetadata withoutView = keyspace.withSwapped(keyspace.views.without("tg_sel"));
        Keyspaces.KeyspacesDiff viewDropped = Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(withoutView));
        long timestamp = FBUtilities.timestampMicros();
        for (Mutation mutation : SchemaKeyspace.convertSchemaDiffToMutations(viewDropped, timestamp))
            mutation.apply();
        assertThat(executeInternal(dropped).isEmpty()).isTrue();
    }

    @Test
    public void testMissedDropsPulled() throws IOException
    {
        for (boolean dropKeyspace : new boolean[]{ false, true })
        {
            SchemaKeyspace.truncate();
            KeyspaceMetadata keyspace = dseFormatKeyspace("pulled");
            SchemaKeyspace.makeCreateKeyspaceMutation(keyspace, FBUtilities.timestampMicros()).build().apply();
            Collection<Mutation> before = SchemaKeyspace.convertSchemaToMutations();

            KeyspaceMetadata after = dropKeyspace ? null : keyspace.withSwapped(keyspace.views.without("pulled_v"));
            Keyspaces.KeyspacesDiff diff = Keyspaces.diff(Keyspaces.of(keyspace),
                                                          after == null ? Keyspaces.none() : Keyspaces.of(after));
            for (Mutation mutation : SchemaKeyspace.convertSchemaDiffToMutations(diff, FBUtilities.timestampMicros()))
                mutation.apply();
            UUID version = SchemaKeyspace.calculateSchemaDigest();
            Collection<Mutation> pulled = SchemaKeyspace.convertSchemaToMutations();

            SchemaKeyspace.truncate();
            before.forEach(Mutation::apply);
            String pulledHidden = "SELECT * FROM system_schema.hidden_columns WHERE keyspace_name = 'pulled'";
            assertThat(executeInternal(pulledHidden).isEmpty()).isFalse();
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                SchemaMutationsSerializer.instance.serialize(pulled, out, MessagingService.current_version);
                SchemaMutationsSerializer.instance.deserialize(new DataInputBuffer(out.getData()),
                                                               MessagingService.current_version)
                                                  .forEach(Mutation::apply);
            }
            assertThat(executeInternal(pulledHidden).isEmpty()).isTrue();
            assertThat(SchemaKeyspace.calculateSchemaDigest()).isEqualTo(version);
        }
    }

    /**
     * The schema updates of keyspaces without a view of DSE's format, as a cluster that never ran DSE makes them, never
     * touch {@code hidden_columns}, and its schema export has nothing of it whatever the mode.
     */
    @Test
    public void testNoHiddenColumnsUpdatesWithoutDseViews()
    {
        KeyspaceMetadata keyspace = mainlineKeyspace("plain");
        TableId hiddenColumns = Schema.instance.getTableMetadata(SchemaConstants.SCHEMA_KEYSPACE_NAME,
                                                                 SchemaKeyspaceTables.HIDDEN_COLUMNS).id;
        List<Mutation> updates = new ArrayList<>();
        updates.add(SchemaKeyspace.makeCreateKeyspaceMutation(keyspace, FBUtilities.timestampMicros()).build());
        KeyspaceMetadata withoutView = keyspace.withSwapped(keyspace.views.without("plain_v"));
        Keyspaces.KeyspacesDiff viewDropped = Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.of(withoutView));
        Keyspaces.KeyspacesDiff keyspaceDropped = Keyspaces.diff(Keyspaces.of(keyspace), Keyspaces.none());
        updates.addAll(SchemaKeyspace.convertSchemaDiffToMutations(viewDropped, FBUtilities.timestampMicros()));
        updates.addAll(SchemaKeyspace.convertSchemaDiffToMutations(keyspaceDropped, FBUtilities.timestampMicros()));
        for (Mutation update : updates)
        {
            assertThat(update.getPartitionUpdate(Schema.instance.getTableMetadata(hiddenColumns))).isNull();
            update.apply();
        }
        for (StorageCompatibilityMode exportMode : List.of(StorageCompatibilityMode.NONE,
                                                           StorageCompatibilityMode.HCD_1,
                                                           StorageCompatibilityMode.CASSANDRA_4))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(exportMode);
            for (Mutation mutation : SchemaKeyspace.convertSchemaToMutations())
                assertThat(mutation.getPartitionUpdate(Schema.instance.getTableMetadata(hiddenColumns)))
                    .describedAs(exportMode.toString())
                    .isNull();
        }

        // a keyspace with a view of DSE's format has its hidden columns deleted with it
        KeyspaceMetadata dse = dseFormatKeyspace("dse");
        Collection<Mutation> drop =
            SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(dse), Keyspaces.none()),
                                                        FBUtilities.timestampMicros());
        assertThat(drop.stream().map(m -> m.getPartitionUpdate(Schema.instance.getTableMetadata(hiddenColumns))))
            .anyMatch(update -> update != null);
    }

    /**
     * A keyspace with a table and a view of it that CQL creates, the view keyed on a regular base column.
     */
    private static KeyspaceMetadata mainlineKeyspace(String name)
    {
        TableMetadata table = TableMetadata.builder(name, name + "_t")
                                           .addPartitionKeyColumn("k", Int32Type.instance)
                                           .addClusteringColumn("c", Int32Type.instance)
                                           .addRegularColumn("v", Int32Type.instance)
                                           .addRegularColumn("a", Int32Type.instance)
                                           .build();
        TableMetadata view = TableMetadata.builder(name, name + "_v")
                                          .kind(TableMetadata.Kind.VIEW)
                                          .addPartitionKeyColumn("v", Int32Type.instance)
                                          .addClusteringColumn("k", Int32Type.instance)
                                          .addClusteringColumn("c", Int32Type.instance)
                                          .build();
        org.apache.cassandra.cql3.WhereClause where;
        try
        {
            where = org.apache.cassandra.cql3.WhereClause.parse("k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL");
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
        ViewMetadata viewMetadata = new ViewMetadata(table.id, table.name, false, where, view);
        return KeyspaceMetadata.create(name, KeyspaceParams.simple(1), Tables.of(table),
                                       Views.builder().put(viewMetadata).build(), Types.none(), UserFunctions.none());
    }

    private static KeyspaceMetadata dseFormatKeyspace(String name)
    {
        KeyspaceMetadata keyspace = mainlineKeyspace(name);
        ViewMetadata view = keyspace.views.getNullable(name + "_v");
        ViewMetadata dseFormat = DseFormatViews.dseFormat(keyspace.tables.getNullable(view.baseTableName), view);
        return keyspace.withSwapped(keyspace.views.withSwapped(dseFormat));
    }

    /** Replaces the rows of the schema tables of this node by those of the DSE node of the fixture. */
    public static void loadSchemaTables(DseViewsNode node) throws IOException
    {
        SchemaKeyspace.truncate();
        Keyspace schema = Keyspace.open(SchemaConstants.SCHEMA_KEYSPACE_NAME);
        Path schemaDirectory = DseFixtures.viewsNodeDirectory(node).resolve(SchemaConstants.SCHEMA_KEYSPACE_NAME);
        try (Stream<Path> directories = Files.list(schemaDirectory))
        {
            for (Path directory : (Iterable<Path>) directories::iterator)
            {
                String table = directory.getFileName().toString().split("-")[0];
                if (schema.getMetadata().tables.getNullable(table) == null)
                    continue;
                ColumnFamilyStore cfs = schema.getColumnFamilyStore(table);
                List<String> failed = cfs.importNewSSTables(Collections.singleton(directory.toString()), false, false,
                                                            false, false, false, false, true);
                assertThat(failed).isEmpty();
            }
        }
    }
}
